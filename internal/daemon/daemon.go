package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	qrcode "github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waE2E"
	wastore "go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"

	"whatsapp-tool/internal/config"
	"whatsapp-tool/internal/extract"
	"whatsapp-tool/internal/push"
	"whatsapp-tool/internal/store"
)

const LinkStatusPath = "/workspace/whatsapp/link-status.txt"

type Daemon struct {
	mu        sync.Mutex
	db        *store.DB
	container *sqlstore.Container
	cli       *whatsmeow.Client
	log       waLog.Logger

	startedAt     time.Time
	state         string // "not_linked", "pairing", "connecting", "connected", "disconnected", "logged_out"
	lastErr       string
	pairing       bool
	pairCancel    context.CancelFunc
	qrUpdatedAt   time.Time
	qrCount       int
	pairDeadline  time.Time
	lastHistSync  time.Time
	histChunks    int
	histMessages  int
	lastEventAt   time.Time

	// Cached connection flags for non-blocking /status (never call IsConnected under socketLock).
	connectedCached atomic.Bool
	loggedInCached  atomic.Bool

	// Stall / keepalive recovery state.
	keepaliveFailCount int
	firstKeepAliveFail time.Time
	lastKeepAliveOK    time.Time // last successful keepalive (probe or whatsmeow signal)
	lastProbeAt        time.Time
	probeInFlight      bool // true while an async liveness probe goroutine is running
	lastClockSample    time.Time // for wall-vs-mono jump detection
	lastClockUnix      int64
	hostSuspendCount   int
	lastHostSuspendAt  time.Time
	lastHostSuspendGap time.Duration
	sendFailCount      int
	lastSendFailAt     time.Time
	lastRecoveryAt     time.Time
	recoveryAttempts   int
	exitFn             func(int)       // tests override; default os.Exit
	probeFn            keepAliveProber // tests override; default DangerousInternals.SendKeepAlive

	push *push.Router // optional real-time webhook push (routes via SQLite; underlying pusher may be nil)
}

func Run() error {
	if err := config.EnsureDirs(); err != nil {
		return err
	}
	_ = os.WriteFile(config.DaemonPIDPath, []byte(fmt.Sprintf("%d\n", os.Getpid())), 0600)

	logger := waLog.Stdout("wa", "INFO", false)

	db, err := store.Open(config.DBPath)
	if err != nil {
		return err
	}
	defer db.Close()

	ctx := context.Background()
	container, err := sqlstore.New(ctx, "sqlite3",
		"file:"+config.SessionDBPath+"?_foreign_keys=on&_busy_timeout=10000&_journal_mode=WAL", logger.Sub("store"))
	if err != nil {
		return fmt.Errorf("open session store: %w", err)
	}
	_ = os.Chmod(config.SessionDBPath, 0600)

	configureDeviceProps()

	d := &Daemon{db: db, container: container, log: logger, startedAt: time.Now(), state: "not_linked"}
	d.push = push.NewRouter(initPush(d.log), store.WebhookRouteStore{DB: db}, d.log)
	defer d.push.Close()
	if err := d.newClient(ctx); err != nil {
		return err
	}

	bgCtx, bgCancel := context.WithCancel(context.Background())
	defer bgCancel()
	d.startBackgroundLoops(bgCtx)

	if d.cli.Store.ID != nil {
		d.setState("connecting", "")
		go d.connectWithRetry()
	} else {
		d.log.Infof("No linked session. Run `wa link` to pair.")
	}

	srv, err := d.startServer()
	if err != nil {
		return err
	}
	srvErr := srv.errCh

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	select {
	case s := <-sigs:
		d.log.Infof("Received %s, shutting down", s)
	case e := <-srvErr:
		if e != nil {
			d.log.Errorf("server error: %v", e)
		}
	}
	bgCancel()
	srv.close()
	d.mu.Lock()
	if d.cli != nil {
		d.cli.Disconnect()
	}
	d.mu.Unlock()
	return nil
}

func configureDeviceProps() {
	wastore.SetOSInfo("wa CLI", [3]uint32{1, 0, 0})
	wastore.DeviceProps.PlatformType = waCompanionReg.DeviceProps_DESKTOP.Enum()
	wastore.DeviceProps.RequireFullSync = proto.Bool(true)
	hs := wastore.DeviceProps.HistorySyncConfig
	if hs == nil {
		hs = &waCompanionReg.DeviceProps_HistorySyncConfig{}
		wastore.DeviceProps.HistorySyncConfig = hs
	}
	hs.FullSyncDaysLimit = proto.Uint32(3650)
	hs.FullSyncSizeMbLimit = proto.Uint32(10240)
	hs.StorageQuotaMb = proto.Uint32(10240)
	hs.SupportInlineContacts = proto.Bool(true)
}

func (d *Daemon) newClient(ctx context.Context) error {
	dev, err := d.container.GetFirstDevice(ctx)
	if err != nil {
		return fmt.Errorf("get device: %w", err)
	}
	cli := whatsmeow.NewClient(dev, d.log.Sub("client"))
	cli.AddEventHandler(d.handleEvent)
	d.mu.Lock()
	d.cli = cli
	d.mu.Unlock()
	return nil
}

func (d *Daemon) client() *whatsmeow.Client {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.cli
}

func (d *Daemon) setState(s, errMsg string) {
	d.mu.Lock()
	prev := d.state
	d.state = s
	if errMsg != "" {
		d.lastErr = errMsg
	}
	d.mu.Unlock()
	_ = d.db.SetMeta("daemon_state", s)
	d.notifyConnection(prev, s, errMsg)
}

func (d *Daemon) connectWithRetry() {
	backoff := 5 * time.Second
	for {
		cli := d.client()
		if cli == nil || cli.Store.ID == nil {
			return
		}
		if cli.IsConnected() {
			return
		}
		err := cli.Connect()
		if err == nil {
			// Connect itself does not always emit Connected before return; seed cache.
			d.cacheConnState(true, true)
			return
		}
		d.log.Warnf("connect failed: %v (retrying in %s)", err, backoff)
		d.setState("disconnected", err.Error())
		time.Sleep(backoff)
		if backoff < 2*time.Minute {
			backoff *= 2
		}
	}
}

// ---------- Linking ----------

func writeLinkStatus(msg string) {
	_ = os.MkdirAll(config.QRDir, 0755)
	_ = os.WriteFile(LinkStatusPath, []byte(time.Now().In(config.DisplayLocation()).Format("2006-01-02 15:04:05 MST")+" "+msg+"\n"), 0644)
}

func writeQR(code string) error {
	if err := os.MkdirAll(config.QRDir, 0755); err != nil {
		return err
	}
	tmp := filepath.Join(config.QRDir, ".link-qr.tmp.png")
	if err := qrcode.WriteFile(code, qrcode.Medium, 512, tmp); err != nil {
		return err
	}
	return os.Rename(tmp, config.QRPNGPath)
}

func (d *Daemon) startLink(total time.Duration) (string, error) {
	d.mu.Lock()
	if d.cli != nil && d.cli.Store.ID != nil {
		d.mu.Unlock()
		return "already_linked", nil
	}
	if d.pairing {
		d.mu.Unlock()
		return "pairing", nil
	}
	d.pairing = true
	ctx, cancel := context.WithTimeout(context.Background(), total)
	d.pairCancel = cancel
	d.pairDeadline = time.Now().Add(total)
	d.qrCount = 0
	d.state = "pairing"
	d.mu.Unlock()

	_ = os.Remove(config.QRPNGPath)
	writeLinkStatus("pairing started; waiting for first QR")
	go d.pairLoop(ctx, cancel)
	return "started", nil
}

func (d *Daemon) pairLoop(ctx context.Context, cancel context.CancelFunc) {
	defer cancel()
	defer func() {
		d.mu.Lock()
		d.pairing = false
		d.pairCancel = nil
		d.mu.Unlock()
	}()

	for round := 1; ; round++ {
		if ctx.Err() != nil {
			break
		}
		cli := d.client()
		if cli.Store.ID != nil {
			return
		}
		if cli.IsConnected() {
			cli.Disconnect()
		}
		qrChan, err := cli.GetQRChannel(ctx)
		if err != nil {
			d.log.Errorf("GetQRChannel: %v", err)
			d.setState("not_linked", err.Error())
			writeLinkStatus("error: " + err.Error())
			return
		}
		if err := cli.Connect(); err != nil {
			d.log.Errorf("connect for pairing: %v", err)
			writeLinkStatus("connect error (retrying): " + err.Error())
			time.Sleep(5 * time.Second)
			continue
		}
		retry := false
		for item := range qrChan {
			switch item.Event {
			case "code":
				if err := writeQR(item.Code); err != nil {
					d.log.Errorf("write QR: %v", err)
					continue
				}
				d.mu.Lock()
				d.qrCount++
				d.qrUpdatedAt = time.Now()
				n := d.qrCount
				d.mu.Unlock()
				writeLinkStatus(fmt.Sprintf("QR #%d ready at %s (valid ~%ds); scan from WhatsApp > Linked devices > Link a device", n, config.QRPNGPath, int(item.Timeout.Seconds())))
				d.log.Infof("QR #%d written to %s", n, config.QRPNGPath)
			case "success":
				d.log.Infof("Pairing successful")
				_ = os.Remove(config.QRPNGPath)
				writeLinkStatus("LINKED successfully; history sync in progress")
				d.setState("connected", "")
				return
			case "timeout":
				d.log.Infof("QR round %d timed out", round)
				retry = true
			default:
				msg := item.Event
				if item.Error != nil {
					msg += ": " + item.Error.Error()
				}
				d.log.Warnf("pairing event: %s", msg)
				writeLinkStatus("pairing event: " + msg)
				if item.Event == "err-client-outdated" || item.Event == "err-scanned-without-multidevice" {
					d.setState("not_linked", msg)
					_ = os.Remove(config.QRPNGPath)
					return
				}
				retry = true
			}
		}
		if !retry {
			break
		}
	}
	cli := d.client()
	if cli.Store.ID == nil {
		cli.Disconnect()
		_ = os.Remove(config.QRPNGPath)
		writeLinkStatus("TIMED OUT without a scan; re-run `wa link` to get a fresh QR")
		d.setState("not_linked", "pairing timed out")
	}
}

// ---------- Event handling ----------

func (d *Daemon) handleEvent(rawEvt any) {
	d.mu.Lock()
	d.lastEventAt = time.Now()
	d.mu.Unlock()
	defer func() {
		if r := recover(); r != nil {
			d.log.Errorf("panic in event handler: %v", r)
		}
	}()
	d.handleHealthEvent(rawEvt)
	d.pushEvent(rawEvt) // optional webhook push of non-message events
	switch evt := rawEvt.(type) {
	case *events.Connected:
		d.cacheConnState(true, true)
		d.markKeepAliveOK(time.Now())
		d.resetClockSample()
		d.mu.Lock()
		d.recoveryAttempts = 0
		d.sendFailCount = 0
		d.mu.Unlock()
		d.setState("connected", "")
		d.log.Infof("Connected")
		go d.refreshContactsAndGroups()
	case *events.Disconnected:
		d.cacheConnState(false, d.loggedInCached.Load())
		d.setState("disconnected", "")
	case *events.LoggedOut:
		d.cacheConnState(false, false)
		d.log.Warnf("Logged out (reason %v); clearing session", evt.Reason)
		d.setState("logged_out", fmt.Sprintf("logged out: %v", evt.Reason))
		go func() {
			cli := d.client()
			cli.Disconnect()
			_ = cli.Store.Delete(context.Background())
			_ = d.newClient(context.Background())
			d.setState("not_linked", "logged out from phone; run `wa link` to relink")
		}()
	case *events.StreamReplaced:
		d.cacheConnState(false, d.loggedInCached.Load())
		d.setState("disconnected", "stream replaced by another connection of this device")
	case *events.PairSuccess:
		d.log.Infof("PairSuccess as %s", evt.ID)
	case *events.KeepAliveTimeout, *events.KeepAliveRestored:
		// handled in handleHealthEvent
	case *events.Message:
		d.storeMessage(evt, true)
	case *events.HistorySync:
		d.storeHistory(evt)
	case *events.Contact:
		if evt.Action != nil {
			a := evt.Action
			jid := evt.JID.String()
			if a.GetPnJID() != "" && strings.HasSuffix(jid, "@lid") {
				_ = d.db.RecordLIDMapping(jid, a.GetPnJID())
			}
			if a.GetLidJID() != "" && strings.HasSuffix(jid, "@s.whatsapp.net") {
				_ = d.db.RecordLIDMapping(a.GetLidJID(), jid)
			}
			_ = d.db.UpsertContact(jid, a.GetLidJID(), a.GetFullName(), a.GetFirstName(), "", "", a.GetUsername())
		}
	case *events.PushName:
		d.mapAlt(evt.JID, evt.JIDAlt)
		_ = d.db.UpsertContact(evt.JID.String(), "", "", "", evt.NewPushName, "", "")
	case *events.GroupInfo:
		if evt.Name != nil {
			_ = d.db.UpsertGroup(evt.JID.String(), evt.Name.Name, "", "", 0, nil)
		}
		if evt.Topic != nil {
			_ = d.db.UpsertGroup(evt.JID.String(), "", evt.Topic.Topic, "", 0, nil)
		}
		if len(evt.Join) > 0 || len(evt.Leave) > 0 {
			go d.refreshGroup(evt.JID)
		}
	case *events.JoinedGroup:
		d.saveGroupInfo(&evt.GroupInfo)
	case *events.MarkChatAsRead:
		if evt.Action != nil {
			_ = d.db.MarkChatReadInDB(evt.JID.String(), evt.Action.GetRead())
		}
	case *events.Receipt:
		if evt.IsFromMe && (evt.Type == types.ReceiptTypeRead || evt.Type == types.ReceiptTypeReadSelf) {
			_ = d.db.MarkChatReadInDB(evt.Chat.String(), true)
		}
	}
}

func (d *Daemon) mapAlt(a, b types.JID) {
	if a.IsEmpty() || b.IsEmpty() {
		return
	}
	if a.Server == types.HiddenUserServer && b.Server == types.DefaultUserServer {
		_ = d.db.RecordLIDMapping(a.ToNonAD().String(), b.ToNonAD().String())
	} else if b.Server == types.HiddenUserServer && a.Server == types.DefaultUserServer {
		_ = d.db.RecordLIDMapping(b.ToNonAD().String(), a.ToNonAD().String())
	}
}

func (d *Daemon) resolveLID(j types.JID) {
	if j.Server != types.HiddenUserServer {
		return
	}
	cli := d.client()
	if cli == nil || cli.Store.LIDs == nil {
		return
	}
	pn, err := cli.Store.LIDs.GetPNForLID(context.Background(), j.ToNonAD())
	if err == nil && !pn.IsEmpty() {
		_ = d.db.RecordLIDMapping(j.ToNonAD().String(), pn.ToNonAD().String())
	}
}

func (d *Daemon) storeMessage(evt *events.Message, live bool) {
	info := evt.Info
	if info.Chat.Server == "newsletter" {
		return
	}
	d.mapAlt(info.Sender, info.SenderAlt)
	if !info.IsGroup {
		d.mapAlt(info.Chat, info.RecipientAlt)
		if !info.IsFromMe {
			d.mapAlt(info.Chat, info.SenderAlt)
		}
	}
	d.resolveLID(info.Chat)
	d.resolveLID(info.Sender)

	msg := evt.Message
	if msg == nil {
		msg = evt.RawMessage
	}
	p := extract.Parse(msg)
	chat := info.Chat.ToNonAD().String()
	sender := info.Sender.ToNonAD().String()
	ts := info.Timestamp.Unix()

	if live {
		d.notifyMessageChange(info, p) // edits / revokes / reactions (no-op for normal messages)
	}
	switch p.Action {
	case extract.ActionSkip:
		return
	case extract.ActionEdit:
		_ = d.db.ApplyEdit(chat, p.TargetID, p.Text, extract.Summarize(p.Text, p.MediaType, p.FileName))
		return
	case extract.ActionRevoke:
		_ = d.db.ApplyRevoke(chat, p.TargetID)
		return
	case extract.ActionReaction:
		_ = d.db.ApplyReaction(chat, p.TargetID, sender, p.Emoji, ts)
		return
	}

	var raw []byte
	if p.Inner != nil {
		raw, _ = proto.Marshal(p.Inner)
	}
	pushName := info.PushName
	if info.IsFromMe {
		pushName = ""
	}
	params := store.UpsertMessageParams{
		ID:              info.ID,
		ChatJID:         chat,
		RawChatJID:      chat,
		SenderJID:       sender,
		RawSenderJID:    sender,
		SenderName:      pushName,
		IsFromMe:        info.IsFromMe,
		Timestamp:       ts,
		Text:            p.Text,
		MediaType:       p.MediaType,
		MimeType:        p.MimeType,
		MediaFilename:   p.FileName,
		MediaSize:       p.FileSize,
		HasMedia:        p.HasMedia,
		QuotedID:        p.QuotedID,
		QuotedSender:    p.QuotedSender,
		QuotedText:      p.QuotedText,
		IsEdited:        evt.IsEdit,
		RawProto:        raw,
		IncrementUnread: live,
		IsRead:          !live,
	}
	if err := d.db.UpsertMessage(params, extract.Summarize(p.Text, p.MediaType, p.FileName)); err != nil {
		d.log.Warnf("store message %s: %v", info.ID, err)
		return
	}
	if live {
		d.notifyMessage(info, p)
	}
}

func (d *Daemon) storeHistory(evt *events.HistorySync) {
	data := evt.Data
	if data == nil {
		return
	}
	for _, m := range data.GetPhoneNumberToLidMappings() {
		_ = d.db.RecordLIDMapping(m.GetLidJID(), m.GetPnJID())
	}
	for _, c := range data.GetInlineContacts() {
		if c.GetPnJID() != "" && c.GetLidJID() != "" {
			_ = d.db.RecordLIDMapping(c.GetLidJID(), c.GetPnJID())
		}
		j := c.GetPnJID()
		if j == "" {
			j = c.GetLidJID()
		}
		_ = d.db.UpsertContact(j, c.GetLidJID(), c.GetFullName(), c.GetFirstName(), "", "", c.GetUsername())
	}
	for _, pn := range data.GetPushnames() {
		if pn.GetID() != "" && pn.GetPushname() != "" {
			_ = d.db.UpsertContact(pn.GetID(), "", "", "", pn.GetPushname(), "", "")
		}
	}
	cli := d.client()
	count := 0
	for _, conv := range data.GetConversations() {
		id := conv.GetID()
		if id == "" {
			continue
		}
		if conv.GetPnJID() != "" && strings.HasSuffix(id, "@lid") {
			_ = d.db.RecordLIDMapping(id, conv.GetPnJID())
		}
		if conv.GetLidJID() != "" && strings.HasSuffix(id, "@s.whatsapp.net") {
			_ = d.db.RecordLIDMapping(conv.GetLidJID(), id)
		}
		name := conv.GetName()
		if name == "" {
			name = conv.GetDisplayName()
		}
		var unread *int
		if data.GetSyncType().String() != "PUSH_NAME" {
			u := int(conv.GetUnreadCount())
			if conv.GetMarkedAsUnread() && u == 0 {
				u = 1
			}
			unread = &u
		}
		lastTS := int64(conv.GetLastMsgTimestamp())
		if lastTS == 0 {
			lastTS = int64(conv.GetConversationTimestamp())
		}
		_ = d.db.UpsertChatMeta(id, name, unread, lastTS)

		chatJID, err := types.ParseJID(id)
		if err != nil {
			continue
		}
		for _, hm := range conv.GetMessages() {
			wm := hm.GetMessage()
			if wm == nil {
				continue
			}
			pe, err := cli.ParseWebMessage(chatJID, wm)
			if err != nil || pe == nil {
				continue
			}
			d.storeMessage(pe, false)
			count++
		}
	}
	d.mu.Lock()
	d.histChunks++
	d.histMessages += count
	d.lastHistSync = time.Now()
	d.mu.Unlock()
	d.log.Infof("History sync chunk type=%s progress=%d: %d conversations, %d messages",
		data.GetSyncType().String(), data.GetProgress(), len(data.GetConversations()), count)
}

func (d *Daemon) refreshContactsAndGroups() {
	cli := d.client()
	if cli == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if contacts, err := cli.Store.Contacts.GetAllContacts(ctx); err == nil {
		for jid, ci := range contacts {
			_ = d.db.UpsertContact(jid.String(), "", ci.FullName, ci.FirstName, ci.PushName, ci.BusinessName, "")
		}
		d.log.Infof("Synced %d contacts from session store", len(contacts))
	}
	if groups, err := cli.GetJoinedGroups(ctx); err == nil {
		for _, g := range groups {
			d.saveGroupInfo(g)
		}
		d.log.Infof("Synced %d groups", len(groups))
	} else {
		d.log.Warnf("GetJoinedGroups: %v", err)
	}
}

func (d *Daemon) refreshGroup(j types.JID) {
	cli := d.client()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if gi, err := cli.GetGroupInfo(ctx, j); err == nil {
		d.saveGroupInfo(gi)
	}
}

func (d *Daemon) saveGroupInfo(g *types.GroupInfo) {
	if g == nil {
		return
	}
	var parts []struct {
		UserJID string
		IsAdmin bool
	}
	for _, p := range g.Participants {
		if !p.LID.IsEmpty() && !p.PhoneNumber.IsEmpty() {
			_ = d.db.RecordLIDMapping(p.LID.String(), p.PhoneNumber.String())
		}
		u := p.JID
		if !p.PhoneNumber.IsEmpty() {
			u = p.PhoneNumber
		}
		parts = append(parts, struct {
			UserJID string
			IsAdmin bool
		}{u.String(), p.IsAdmin || p.IsSuperAdmin})
	}
	owner := g.OwnerJID.String()
	if !g.OwnerPN.IsEmpty() {
		owner = g.OwnerPN.String()
	}
	if g.OwnerJID.IsEmpty() && g.OwnerPN.IsEmpty() {
		owner = ""
	}
	cnt := g.ParticipantCount
	if cnt == 0 {
		cnt = len(g.Participants)
	}
	_ = d.db.UpsertGroup(g.JID.String(), g.Name, g.Topic, owner, cnt, parts)
}

// ---------- RPC server (unix socket, owner-only) ----------

type server struct {
	ln    net.Listener
	hs    *http.Server
	errCh chan error
}

func (s *server) close() {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_ = s.hs.Shutdown(ctx)
	_ = os.Remove(config.SocketPath)
}

func (d *Daemon) startServer() (*server, error) {
	_ = os.Remove(config.SocketPath)
	old := syscall.Umask(0077)
	ln, err := net.Listen("unix", config.SocketPath)
	syscall.Umask(old)
	if err != nil {
		return nil, fmt.Errorf("listen %s: %w", config.SocketPath, err)
	}
	_ = os.Chmod(config.SocketPath, 0600)

	mux := http.NewServeMux()
	mux.HandleFunc("/status", d.hStatus)
	mux.HandleFunc("/link", d.hLink)
	mux.HandleFunc("/media", d.hMedia)
	mux.HandleFunc("/send", d.hSend)
	mux.HandleFunc("/send-file", d.hSendFile)
	mux.HandleFunc("/mark-read", d.hMarkRead)
	mux.HandleFunc("/refresh", d.hRefresh)
	mux.HandleFunc("/push-test", d.hPushTest)

	s := &server{ln: ln, hs: &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}, errCh: make(chan error, 1)}
	go func() {
		if err := s.hs.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.errCh <- err
		}
	}()
	return s, nil
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeErr(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func decode(r *http.Request, v any) error {
	defer r.Body.Close()
	return json.NewDecoder(r.Body).Decode(v)
}

type StatusResp struct {
	State            string `json:"state"`
	Linked           bool   `json:"linked"`
	Connected        bool   `json:"connected"`
	LoggedIn         bool   `json:"logged_in"`
	Account          string `json:"account,omitempty"`
	AccountLID       string `json:"account_lid,omitempty"`
	PushName         string `json:"push_name,omitempty"`
	PID              int    `json:"pid"`
	Uptime           string `json:"uptime"`
	WallUptime       string `json:"wall_uptime,omitempty"`
	LastError        string `json:"last_error,omitempty"`
	Pairing          bool   `json:"pairing"`
	QRPath           string `json:"qr_path,omitempty"`
	QRCount          int    `json:"qr_count,omitempty"`
	QRUpdated        string `json:"qr_updated,omitempty"`
	PairDeadline     string `json:"pair_deadline,omitempty"`
	HistoryChunks    int    `json:"history_chunks"`
	HistoryMessages  int    `json:"history_messages"`
	LastHistorySync  string `json:"last_history_sync,omitempty"`
	LastKeepAliveOK  string `json:"last_keepalive_ok,omitempty"`
	KeepAliveAgeSec  int64  `json:"keepalive_age_sec"`
	LastEventAt      string `json:"last_event_at,omitempty"`
	LivenessOK            bool   `json:"liveness_ok"`
	HostSuspendCount      int    `json:"host_suspend_count,omitempty"`
	LastHostSuspendAt     string `json:"last_host_suspend_at,omitempty"`
	LastHostSuspendGap    string `json:"last_host_suspend_gap,omitempty"`
	LastHostSuspendGapSec int64  `json:"last_host_suspend_gap_sec,omitempty"`
}

func (d *Daemon) status() StatusResp {
	// Never call cli.IsConnected / IsLoggedIn here: those take whatsmeow's socketLock and
	// can block for minutes when Disconnect is wedged on a websocket close. Use cached
	// flags updated from connection events instead.
	d.mu.Lock()
	r := StatusResp{
		State:           d.state,
		PID:             os.Getpid(),
		Uptime:          time.Since(d.startedAt).Round(time.Second).String(),
		LastError:       d.lastErr,
		Pairing:         d.pairing,
		HistoryChunks:   d.histChunks,
		HistoryMessages: d.histMessages,
		Connected:       d.connectedCached.Load(),
		LoggedIn:        d.loggedInCached.Load(),
	}
	cli := d.cli
	pairing := d.pairing
	qrCount := d.qrCount
	qrUpdated := d.qrUpdatedAt
	pairDeadline := d.pairDeadline
	lastHist := d.lastHistSync
	startedAt := d.startedAt
	lastKA := d.lastKeepAliveOK
	lastEvt := d.lastEventAt
	suspendCount := d.hostSuspendCount
	lastSuspendAt := d.lastHostSuspendAt
	lastSuspendGap := d.lastHostSuspendGap
	d.mu.Unlock()

	loc := config.DisplayLocation()
	if !startedAt.IsZero() {
		r.WallUptime = wallSince(startedAt).Round(time.Second).String()
	}
	if suspendCount > 0 {
		r.HostSuspendCount = suspendCount
		if !lastSuspendAt.IsZero() {
			r.LastHostSuspendAt = lastSuspendAt.In(loc).Format("2006-01-02 15:04:05 MST")
		}
		if lastSuspendGap > 0 {
			r.LastHostSuspendGap = lastSuspendGap.Round(time.Second).String()
			r.LastHostSuspendGapSec = int64(lastSuspendGap / time.Second)
		}
	}
	if !lastKA.IsZero() {
		r.LastKeepAliveOK = lastKA.In(loc).Format("2006-01-02 15:04:05 MST")
		r.KeepAliveAgeSec = int64(wallSince(lastKA) / time.Second)
	}
	if !lastEvt.IsZero() {
		r.LastEventAt = lastEvt.In(loc).Format("2006-01-02 15:04:05 MST")
	}
	r.LivenessOK = d.livenessOK()
	if cli != nil && cli.Store != nil && cli.Store.ID != nil {
		r.Linked = true
		r.Account = cli.Store.ID.ToNonAD().String()
		if !cli.Store.LID.IsEmpty() {
			r.AccountLID = cli.Store.LID.ToNonAD().String()
		}
		r.PushName = cli.Store.PushName
		// If we have never received a Connected event yet but Store.ID exists, treat
		// LoggedIn as true for display when cache says so or state is connecting.
		if r.State == "connected" || r.State == "connecting" {
			if !r.LoggedIn {
				r.LoggedIn = true
				d.loggedInCached.Store(true)
			}
		}
	}
	if pairing {
		if _, err := os.Stat(config.QRPNGPath); err == nil {
			r.QRPath = config.QRPNGPath
		}
		r.QRCount = qrCount
		if !qrUpdated.IsZero() {
			r.QRUpdated = qrUpdated.In(loc).Format("15:04:05 MST")
		}
		r.PairDeadline = pairDeadline.In(loc).Format("15:04:05 MST")
	}
	if !lastHist.IsZero() {
		r.LastHistorySync = lastHist.In(loc).Format("2006-01-02 15:04:05 MST")
	}
	return r
}

func (d *Daemon) hStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, 200, d.status())
}

func (d *Daemon) hLink(w http.ResponseWriter, r *http.Request) {
	var req struct {
		TimeoutSec int `json:"timeout_sec"`
	}
	_ = decode(r, &req)
	if req.TimeoutSec <= 0 {
		req.TimeoutSec = 600
	}
	res, err := d.startLink(time.Duration(req.TimeoutSec) * time.Second)
	if err != nil {
		writeErr(w, 500, err)
		return
	}
	writeJSON(w, 200, map[string]any{"result": res, "status": d.status()})
}

func (d *Daemon) hRefresh(w http.ResponseWriter, r *http.Request) {
	go d.refreshContactsAndGroups()
	writeJSON(w, 200, map[string]string{"result": "refresh started"})
}

func (d *Daemon) requireOnline() (*whatsmeow.Client, error) {
	cli := d.client()
	if cli == nil || cli.Store.ID == nil {
		return nil, errors.New("not linked; run `wa link`")
	}
	// Prefer cached flags so a wedged socketLock does not hang send/media RPCs forever.
	if !d.connectedCached.Load() || !d.loggedInCached.Load() {
		return nil, errors.New("not connected to WhatsApp right now; check `wa status`")
	}
	if age := d.keepAliveAge(); age >= SilentDeadThreshold {
		go d.checkConnectionHealth()
		return nil, fmt.Errorf("connection liveness stale (%s since last keepalive); recovering — retry shortly", age.Round(time.Second))
	}
	return cli, nil
}

func (d *Daemon) hMedia(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID   string `json:"id"`
		Chat string `json:"chat"`
	}
	if err := decode(r, &req); err != nil {
		writeErr(w, 400, err)
		return
	}
	sm, err := d.db.GetMessageByID(req.ID, req.Chat)
	if err != nil {
		writeErr(w, 404, err)
		return
	}
	if sm.MediaPath != "" {
		if st, err := os.Stat(sm.MediaPath); err == nil && st.Size() > 0 {
			writeJSON(w, 200, map[string]any{"path": sm.MediaPath, "cached": true, "mime": sm.MimeType, "type": sm.MediaType})
			return
		}
	}
	if sm.MediaType == "" || len(sm.RawProto) == 0 {
		writeErr(w, 400, fmt.Errorf("message %s has no downloadable media", req.ID))
		return
	}
	cli, err := d.requireOnline()
	if err != nil {
		writeErr(w, 503, err)
		return
	}
	var m waE2E.Message
	if err := proto.Unmarshal(sm.RawProto, &m); err != nil {
		writeErr(w, 500, fmt.Errorf("decode stored message: %w", err))
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Minute)
	defer cancel()
	data, err := cli.DownloadAny(ctx, &m)
	if err != nil {
		writeErr(w, 502, fmt.Errorf("download failed (old media may have expired from WhatsApp servers): %w", err))
		return
	}
	if err := os.MkdirAll(config.MediaDir, 0755); err != nil {
		writeErr(w, 500, err)
		return
	}
	fname := extract.SafeMediaFilename(sm.ID, sm.MediaType, sm.MimeType, sm.MediaFilename)
	path := filepath.Join(config.MediaDir, fname)
	if err := os.WriteFile(path, data, 0644); err != nil {
		writeErr(w, 500, err)
		return
	}
	_ = d.db.UpdateMediaPath(sm.ChatJID, sm.ID, path)
	writeJSON(w, 200, map[string]any{"path": path, "cached": false, "bytes": len(data), "mime": sm.MimeType, "type": sm.MediaType})
}

// sendTarget converts a canonical chat JID string into a types.JID for sending.
func sendTarget(chat string) (types.JID, error) {
	j, err := types.ParseJID(store.CleanJID(chat))
	if err != nil {
		return types.JID{}, err
	}
	return j, nil
}

func (d *Daemon) recordSent(chat types.JID, id string, ts time.Time, msg *waE2E.Message) {
	cli := d.client()
	me := ""
	if cli != nil && cli.Store.ID != nil {
		me = cli.Store.ID.ToNonAD().String()
	}
	p := extract.Parse(msg)
	var raw []byte
	if p.Inner != nil {
		raw, _ = proto.Marshal(p.Inner)
	}
	_ = d.db.UpsertMessage(store.UpsertMessageParams{
		ID: id, ChatJID: chat.String(), RawChatJID: chat.String(), SenderJID: me, RawSenderJID: me,
		IsFromMe: true, Timestamp: ts.Unix(), Text: p.Text, MediaType: p.MediaType, MimeType: p.MimeType,
		MediaFilename: p.FileName, MediaSize: p.FileSize, HasMedia: p.HasMedia, QuotedID: p.QuotedID,
		QuotedSender: p.QuotedSender, QuotedText: p.QuotedText, RawProto: raw, IsRead: true,
	}, extract.Summarize(p.Text, p.MediaType, p.FileName))
	d.notifyMessageSent(chat, me, id, ts.Unix(), p)
}

func (d *Daemon) quoteContext(chat, replyTo string) (*waE2E.ContextInfo, error) {
	if replyTo == "" {
		return nil, nil
	}
	sm, err := d.db.GetMessageByID(replyTo, chat)
	if err != nil {
		return nil, fmt.Errorf("reply-to message: %w", err)
	}
	ci := &waE2E.ContextInfo{StanzaID: proto.String(sm.ID)}
	participant := sm.RawSenderJID
	if participant == "" {
		participant = sm.SenderJID
	}
	if participant != "" {
		ci.Participant = proto.String(participant)
	}
	if len(sm.RawProto) > 0 {
		var qm waE2E.Message
		if proto.Unmarshal(sm.RawProto, &qm) == nil {
			ci.QuotedMessage = &qm
		}
	}
	return ci, nil
}

func (d *Daemon) hSend(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, 405, errors.New("POST required"))
		return
	}
	var req struct {
		Chat    string `json:"chat"`
		Text    string `json:"text"`
		ReplyTo string `json:"reply_to"`
	}
	if err := decode(r, &req); err != nil {
		writeErr(w, 400, err)
		return
	}
	if strings.TrimSpace(req.Text) == "" || req.Chat == "" {
		writeErr(w, 400, errors.New("chat and text are required"))
		return
	}
	cli, err := d.requireOnline()
	if err != nil {
		writeErr(w, 503, err)
		return
	}
	to, err := sendTarget(req.Chat)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	ci, err := d.quoteContext(req.Chat, req.ReplyTo)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	var msg *waE2E.Message
	if ci != nil {
		msg = &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String(req.Text), ContextInfo: ci}}
	} else {
		msg = &waE2E.Message{Conversation: proto.String(req.Text)}
	}
	ctx, cancel := context.WithTimeout(r.Context(), SendTimeout)
	defer cancel()
	resp, err := cli.SendMessage(ctx, to, msg)
	if err != nil {
		if isTimeoutErr(err) {
			err = fmt.Errorf("send timed out after %s (connection may be stalled): %w", SendTimeout, err)
			d.noteSendFailure(err)
		} else if strings.Contains(strings.ToLower(err.Error()), "websocket") ||
			strings.Contains(strings.ToLower(err.Error()), "not connected") {
			d.noteSendFailure(err)
		}
		writeErr(w, 502, err)
		return
	}
	d.recordSent(to, resp.ID, resp.Timestamp, msg)
	writeJSON(w, 200, map[string]any{"id": resp.ID, "timestamp": resp.Timestamp.Unix(), "chat": to.String()})
}

func (d *Daemon) hSendFile(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, 405, errors.New("POST required"))
		return
	}
	var req struct {
		Chat    string `json:"chat"`
		Path    string `json:"path"`
		Caption string `json:"caption"`
		ReplyTo string `json:"reply_to"`
	}
	if err := decode(r, &req); err != nil {
		writeErr(w, 400, err)
		return
	}
	data, err := os.ReadFile(req.Path)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	cli, err := d.requireOnline()
	if err != nil {
		writeErr(w, 503, err)
		return
	}
	to, err := sendTarget(req.Chat)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	ci, err := d.quoteContext(req.Chat, req.ReplyTo)
	if err != nil {
		writeErr(w, 400, err)
		return
	}
	kind, mimeType := ClassifyFile(req.Path, data)
	ctx, cancel := context.WithTimeout(r.Context(), SendFileTimeout)
	defer cancel()
	mt := map[string]whatsmeow.MediaType{"image": whatsmeow.MediaImage, "video": whatsmeow.MediaVideo, "audio": whatsmeow.MediaAudio, "document": whatsmeow.MediaDocument}[kind]
	up, err := cli.Upload(ctx, data, mt)
	if err != nil {
		if isTimeoutErr(err) {
			err = fmt.Errorf("upload timed out after %s (connection may be stalled): %w", SendFileTimeout, err)
			d.noteSendFailure(err)
		}
		writeErr(w, 502, fmt.Errorf("upload: %w", err))
		return
	}
	msg := BuildMediaMessage(kind, mimeType, filepath.Base(req.Path), req.Caption, up, uint64(len(data)), ci)
	resp, err := cli.SendMessage(ctx, to, msg)
	if err != nil {
		if isTimeoutErr(err) {
			err = fmt.Errorf("send-file timed out after %s (connection may be stalled): %w", SendFileTimeout, err)
			d.noteSendFailure(err)
		}
		writeErr(w, 502, err)
		return
	}
	d.recordSent(to, resp.ID, resp.Timestamp, msg)
	writeJSON(w, 200, map[string]any{"id": resp.ID, "timestamp": resp.Timestamp.Unix(), "chat": to.String(), "kind": kind, "mime": mimeType})
}

func (d *Daemon) hMarkRead(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeErr(w, 405, errors.New("POST required"))
		return
	}
	var req struct {
		Chat string `json:"chat"`
	}
	if err := decode(r, &req); err != nil {
		writeErr(w, 400, err)
		return
	}
	cli, err := d.requireOnline()
	if err != nil {
		writeErr(w, 503, err)
		return
	}
	refs, err := d.db.GetMessagesToMarkRead(req.Chat)
	if err != nil {
		writeErr(w, 500, err)
		return
	}
	if len(refs) == 0 {
		_ = d.db.MarkChatReadInDB(req.Chat, true)
		writeJSON(w, 200, map[string]any{"marked": 0})
		return
	}
	isGroup := strings.HasSuffix(req.Chat, "@g.us")
	type key struct{ chat, sender string }
	groups := map[key][]string{}
	latest := map[key]int64{}
	for _, ref := range refs {
		k := key{chat: ref.RawChatJID}
		if isGroup {
			k.sender = ref.RawSenderJID
		}
		groups[k] = append(groups[k], ref.ID)
		if ref.Timestamp > latest[k] {
			latest[k] = ref.Timestamp
		}
	}
	ctx, cancel := context.WithTimeout(r.Context(), 60*time.Second)
	defer cancel()
	marked := 0
	for k, ids := range groups {
		chatJID, err := types.ParseJID(k.chat)
		if err != nil {
			continue
		}
		var sender types.JID
		if k.sender != "" {
			sender, _ = types.ParseJID(k.sender)
		}
		if err := cli.MarkRead(ctx, ids, time.Unix(latest[k], 0), chatJID, sender); err != nil {
			writeErr(w, 502, err)
			return
		}
		marked += len(ids)
	}
	_ = d.db.MarkChatReadInDB(req.Chat, true)
	writeJSON(w, 200, map[string]any{"marked": marked})
}

/**
 * 
 */
package com.wizcom.fix.simulator;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.lang.reflect.Method;
import java.nio.charset.StandardCharsets;
import java.text.SimpleDateFormat;
import java.util.Collections;
import java.util.Date;
import java.util.HashSet;
import java.util.Iterator;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.Timer;
import java.util.TimerTask;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;

import org.quickfixj.jmx.mbean.session.SessionAdmin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.mysql.jdbc.Field;

import quickfix.ConfigError;
import quickfix.DefaultMessageFactory;
import quickfix.DoNotSend;
import quickfix.FieldConvertError;
import quickfix.FieldNotFound;
import quickfix.IncorrectDataFormat;
import quickfix.IncorrectTagValue;
import quickfix.IntField;
import quickfix.Message;
import quickfix.MessageStore;
import quickfix.MessageCracker;
import quickfix.MessageUtils;
import quickfix.RejectLogon;
import quickfix.Session;
import quickfix.SessionID;
import quickfix.SessionNotFound;
import quickfix.SessionSettings;
import quickfix.StringField;
import quickfix.UnsupportedMessageType;
import quickfix.field.*;
import quickfix.fix44.Heartbeat;
import quickfix.fix44.Message.Header;
import quickfix.fix44.TestRequest;
import quickfix.fix44.TradeCaptureReport;
import quickfix.fix44.TradeCaptureReportAck;
import quickfix.fix44.component.CommissionData;
import quickfix.fix44.component.Instrument;
import quickfix.fix44.component.Parties;

import com.wizcom.fix.simulator.compliance.CompliancePipeline;
import com.wizcom.fix.simulator.compliance.LifecycleStateStore;

/**
 * @author subhash
 *
 */
public class WizFixApplication extends MessageCracker implements quickfix.Application {

	private static final Logger log = LoggerFactory.getLogger(WizFixApplication.class);
	private static int nextID = 1;
	private SessionSettings settings;
	
	private boolean heartBtDelay=false; // HearbeatDelay=True / false
	private int heartBtDelayTime=15;
	private int heartBtDelayCount=10;
	private int heartbeatcount = 0;
	
	private boolean responseMsgDelay=false;
	private int responseMsgDelayTime=15;

	int myOption=0;
//	TimedScan timedScanner = new TimedScan(System.in);
	private boolean traceNotAvailable = false;

	private final CompliancePipeline compliancePipeline;

	/** Sessions waiting to send Logon back to initiator (LogonDelay); ignore all messages until we send Logon. */
	private final Set<SessionID> pendingLogonResponseSessions = Collections.synchronizedSet(new HashSet<>());
	/** Wall-clock time (ms) when outbound Logon may be sent on the wire; set on inbound Logon, enforced in toAdmin. */
	private final ConcurrentMap<SessionID, Long> logonWireDelayUntilMs = new ConcurrentHashMap<>();
	/** Sessions waiting to send Heartbeat to initiator (HeartBtDelay); app messages are queued and replayed after delay. */
	private final Set<SessionID> pendingHeartbeatResponseSessions = Collections.synchronizedSet(new HashSet<>());
	/** App messages (AE etc.) received during HeartBtDelay; replayed after delay completes. Key = SessionID, value = queue of raw FIX strings. */
	private final ConcurrentMap<SessionID, ConcurrentLinkedQueue<String>> heartbeatDelayAppMessageQueue = new ConcurrentHashMap<>();
	/** Single-thread executor to run queued app message processing after Heartbeat is sent (avoids sending SPEN from inside toAdmin). */
	private static final ExecutorService heartbeatDelayQueueExecutor = Executors.newSingleThreadExecutor(r -> {
		Thread t = new Thread(r, "HeartBtDelay-queue-processor");
		t.setDaemon(true);
		return t;
	});

	/** All from config at startup: primary = quickfixj-server.cfg, secondary = quickfixj-server-secondary.cfg. No defaults. */
	private final String simulatorRoleFromConfig;
	private final boolean logonRequiredFromConfig;
	private final boolean logonDelayFromConfig;
	private final int logonDelaySecsFromConfig;
	private final boolean heartBeatRequiredFromConfig;
	private final boolean heartBtDelayFromConfig;
	private final int heartBtDelayCountFromConfig;
	private final int heartBtDelayTimeFromConfig;
	private final boolean traceNotAvailableFromConfig;
	private final int traceNotAvailableIntervelFromConfig;
	private final boolean responseMsgDelayFromConfig;
	private final int responseMsgDelayTimeFromConfig;
	private final boolean sendMatchStatusAckFromConfig;
	private final int matchStatusAckDelaySecsFromConfig;

	private final MatchStatusContextStore matchStatusContextStore = new MatchStatusContextStore();
	/** Secondary only: JPMS and JPMB reports stay open until the opposite side compares. */
	private final TwoPartyMatchBook twoPartyMatchBook = new TwoPartyMatchBook();

	/** Wall-clock session timeout: after successful Logon, optional timer per SessionID (ignores traffic). Parsed with Boolean.parseBoolean (True/False). */
	private final boolean sessionTimeoutRequiredFromConfig;
	private final int sessionTimeoutSecondsFromConfig;
	/** Config key isLogoutRequiredatSessionTimeout: if True, send Logout when timeout fires; if False, do nothing. Missing key defaults True. */
	private final boolean isLogoutRequiredAtSessionTimeoutFromConfig;
	private volatile ScheduledExecutorService sessionTimeoutScheduler;
	private final ConcurrentMap<SessionID, ScheduledFuture<?>> sessionTimeoutTasks = new ConcurrentHashMap<>();
	/** Schedules delayed AE responses off the QF/J session dispatcher so heartbeats keep flowing during ResponseMsgDelay. */
	private volatile ScheduledExecutorService responseDelayScheduler;
	/** Bumped on logout/disconnect so in-flight ResponseMsgDelay tasks never send AE on a dead/replaced session. */
	private final ConcurrentMap<SessionID, AtomicLong> sessionEpoch = new ConcurrentHashMap<>();
	/** Pending ResponseMsgDelay futures per session — cancelled on logout so continuous delayed AEs stop when gateway drops. */
	private final ConcurrentMap<SessionID, ConcurrentLinkedQueue<ScheduledFuture<?>>> pendingDelayedResponses = new ConcurrentHashMap<>();
	/** Last inbound admin/app activity (ms); used to force-disconnect zombie sessions so reconnect Logon is accepted. */
	private final ConcurrentMap<SessionID, Long> lastInboundMs = new ConcurrentHashMap<>();
	/** If no inbound for this many ms while still "logged on", disconnect so gateway's next Logon is not rejected as duplicate. */
	private static final long STALE_INBOUND_DISCONNECT_MS = 90_000L;

	/** Optional: on Logon, fetch max sequence from DB and align session (QuickFIX/J 2.3.0 Session API). Set by Simulator when UseJdbcStore=Y. */
	private volatile SessionSequenceFromDB sessionSequenceFromDB;
	/** Allocates FINRA TradeID / control numbers (1003) unique per control date (DB-backed when JDBC is on). */
	private volatile ControlNumberAllocator controlNumberAllocator;
	/** Last "expecting N" from Logout 58, by session; used on next Logon so we never send lower than N if DB was overwritten. */
	private final ConcurrentMap<SessionID, Integer> lastExpectedFromUsBySession = new ConcurrentHashMap<>();

	/**
	 * SessionIDs from config where LogOnRejectRequired=Y. QuickFIX/J may pass a runtime SessionID that does not equal the
	 * config map key ({@code getOrCreateSessionProperties} then only inherits [default]); we match with normalized equality
	 * and optional sender/target swap.
	 */
	private final Set<SessionID> logonRejectRequiredConfiguredSessions;

	public void setSessionSequenceFromDB(SessionSequenceFromDB sessionSequenceFromDB) {
		this.sessionSequenceFromDB = sessionSequenceFromDB;
	}

	public void setControlNumberAllocator(ControlNumberAllocator controlNumberAllocator) {
		this.controlNumberAllocator = controlNumberAllocator;
	}

	private static int getNextSenderMsgSeqNumFromSession(Session session) {
		return SessionSequenceUtil.getNextSenderMsgSeqNum(session);
	}

	/** Common FIX tag numbers to human-readable names (for incoming message log). */
	private static final java.util.Map<Integer, String> FIX_TAG_NAMES = new java.util.HashMap<>();
	static {
		FIX_TAG_NAMES.put(8, "BeginString");
		FIX_TAG_NAMES.put(9, "BodyLength");
		FIX_TAG_NAMES.put(35, "MsgType");
		FIX_TAG_NAMES.put(34, "MsgSeqNum (Sequence number)");
		FIX_TAG_NAMES.put(49, "SenderCompID");
		FIX_TAG_NAMES.put(50, "SenderSubID");
		FIX_TAG_NAMES.put(52, "SendingTime");
		FIX_TAG_NAMES.put(56, "TargetCompID");
		FIX_TAG_NAMES.put(57, "TargetSubID");
		FIX_TAG_NAMES.put(98, "EncryptMethod");
		FIX_TAG_NAMES.put(108, "HeartBtInt");
		FIX_TAG_NAMES.put(10, "CheckSum");
		FIX_TAG_NAMES.put(36, "NewSeqNo");
		FIX_TAG_NAMES.put(43, "PossDupFlag");
		FIX_TAG_NAMES.put(58, "Text");
		FIX_TAG_NAMES.put(112, "TestReqID");
		FIX_TAG_NAMES.put(123, "GapFillFlag");
		FIX_TAG_NAMES.put(789, "NextExpectedMsgSeqNum");
		FIX_TAG_NAMES.put(553, "Username");
		FIX_TAG_NAMES.put(554, "Password");
		FIX_TAG_NAMES.put(141, "ResetSeqNumFlag");
		FIX_TAG_NAMES.put(369, "LastMsgSeqNumProcessed");
		FIX_TAG_NAMES.put(37, "OrderID");
		FIX_TAG_NAMES.put(11, "ClOrdID");
		FIX_TAG_NAMES.put(17, "ExecID");
		FIX_TAG_NAMES.put(31, "LastPx");
		FIX_TAG_NAMES.put(32, "LastQty");
		FIX_TAG_NAMES.put(60, "TransactTime");
		FIX_TAG_NAMES.put(150, "ExecType");
		FIX_TAG_NAMES.put(151, "LeavesQty");
		FIX_TAG_NAMES.put(38, "OrderQty");
		FIX_TAG_NAMES.put(39, "OrdStatus");
		FIX_TAG_NAMES.put(54, "Side");
		FIX_TAG_NAMES.put(55, "Symbol");
		FIX_TAG_NAMES.put(1, "Account");
		FIX_TAG_NAMES.put(44, "Price");
		FIX_TAG_NAMES.put(6, "AvgPx");
		FIX_TAG_NAMES.put(14, "CumQty");
		FIX_TAG_NAMES.put(80, "AllocQty");
	}
	/** MsgType (35) value to name for log. */
	private static String msgTypeName(String value) {
		if (value == null) return "";
		switch (value) {
			case "A": return "Logon";
			case "5": return "Logout";
			case "0": return "Heartbeat";
			case "1": return "TestRequest";
			case "2": return "ResendRequest";
			case "4": return "SequenceReset";
			case "3": return "Reject";
			case "r": return "TradeCaptureReportRequest";
			case "AE": return "TradeCaptureReport";
			case "AR": return "TradeCaptureReportAck";
			default: return value;
		}
	}

	/**
	 * Log each tag of the incoming message with a human-readable description.
	 * Call after logging the raw message string.
	 */
	private void logIncomingMessageTags(Message msg) {
		String raw = msg.toString();
		// Split by SOH (FIX delimiter) or by pattern "digit(s)=" so we get tag=value pairs
		String[] pairs = raw.split("\u0001");
		if (pairs.length <= 1) {
			// No SOH: split by lookahead for \d+=
			pairs = raw.split("(?=\\d+=)");
		}
		for (String pair : pairs) {
			String p = pair.trim();
			if (p.isEmpty()) continue;
			int eq = p.indexOf('=');
			if (eq <= 0) continue;
			String tagStr = p.substring(0, eq);
			String value = p.substring(eq + 1);
			try {
				int tag = Integer.parseInt(tagStr);
				String name = FIX_TAG_NAMES.get(tag);
				if (tag == 35 && !value.isEmpty()) {
					String mt = msgTypeName(value);
					log.info("  {} = {}  -->  MsgType = {} ({})", tagStr, value, value, mt);
				} else if (name != null) {
					log.info("  {} = {}  -->  {} = {}", tagStr, value, name, value);
				} else {
					log.info("  {} = {}  -->  Tag {} = {}", tagStr, value, tag, value);
				}
			} catch (NumberFormatException e) {
				log.info("  {} = {}  -->  (tag) = {}", tagStr, value, value);
			}
		}
	}
	
		
//    private SessionID currentSession;
//    private DataDictionary dictionary;
    
    public SessionSettings getSettings() {
        return settings;
    }
    
	public WizFixApplication() {
		// No-arg constructor: config not loaded; caller must use WizFixApplication(settings) for primary/secondary
		this.simulatorRoleFromConfig = "Primary";
		this.logonRequiredFromConfig = true;
		this.logonDelayFromConfig = false;
		this.logonDelaySecsFromConfig = 0;
		this.heartBeatRequiredFromConfig = true;
		this.heartBtDelayFromConfig = false;
		this.heartBtDelayCountFromConfig = 0;
		this.heartBtDelayTimeFromConfig = 0;
		this.traceNotAvailableFromConfig = false;
		this.traceNotAvailableIntervelFromConfig = 120;
		this.responseMsgDelayFromConfig = false;
		this.responseMsgDelayTimeFromConfig = 0;
		this.sendMatchStatusAckFromConfig = true;
		this.matchStatusAckDelaySecsFromConfig = 0;
		this.sessionTimeoutRequiredFromConfig = false;
		this.sessionTimeoutSecondsFromConfig = 0;
		this.isLogoutRequiredAtSessionTimeoutFromConfig = true;
		this.logonRejectRequiredConfiguredSessions = Collections.emptySet();
		this.compliancePipeline = new CompliancePipeline();
	}

	public WizFixApplication(SessionSettings settings) throws ConfigError, FieldConvertError {
		this(settings, null);
	}

	public WizFixApplication(SessionSettings settings, String configResourceName) throws ConfigError, FieldConvertError {
		this(settings, configResourceName, null);
	}

	public WizFixApplication(SessionSettings settings, String configResourceName, LifecycleStateStore lifecycleStore) throws ConfigError, FieldConvertError {
		this.settings = settings;
		this.compliancePipeline = new CompliancePipeline(lifecycleStore);
		// Read all required keys from loaded config. No defaults — missing key throws ConfigError.
		this.simulatorRoleFromConfig = requireStringFromDefault(settings, "SimulatorRole");
		this.logonRequiredFromConfig = requireBoolFromDefault(settings, "LogonRequired");
		this.logonDelayFromConfig = requireBoolFromDefault(settings, "LogonDelay");
		this.logonDelaySecsFromConfig = requireIntFromDefault(settings, "LogonDelayinSecs");
		this.heartBeatRequiredFromConfig = requireBoolFromDefault(settings, "HeartBeat_Required");
		this.heartBtDelayFromConfig = requireBoolFromDefault(settings, "HeartBtDelay");
		this.heartBtDelayCountFromConfig = requireIntFromDefault(settings, "HeartBtDelayCount");
		this.heartBtDelayTimeFromConfig = requireIntFromDefault(settings, "HeartBtDelayTime");
		this.traceNotAvailableFromConfig = requireBoolFromDefault(settings, "TraceNotAvailable");
		this.traceNotAvailableIntervelFromConfig = requireIntFromDefault(settings, "TraceNotAvailableIntervel");
		this.responseMsgDelayFromConfig = requireBoolFromDefault(settings, "ResponseMsgDelay");
		this.responseMsgDelayTimeFromConfig = requireIntFromDefault(settings, "ResponseMsgDelayTime");
		this.sendMatchStatusAckFromConfig = readSendMatchStatusAck(settings);
		this.matchStatusAckDelaySecsFromConfig = readMatchStatusAckDelaySecs(settings);
		this.sessionTimeoutRequiredFromConfig = readSessionTimeoutRequired(settings);
		this.sessionTimeoutSecondsFromConfig = readSessionTimeoutSeconds(settings);
		this.isLogoutRequiredAtSessionTimeoutFromConfig = readIsLogoutRequiredAtSessionTimeout(settings);
		this.logonRejectRequiredConfiguredSessions = Collections.unmodifiableSet(loadLogonRejectRequiredSessionIds(settings));
		if (!logonRejectRequiredConfiguredSessions.isEmpty()) {
			log.info("LogOnRejectRequired=Y for {} session(s): {}", logonRejectRequiredConfiguredSessions.size(), logonRejectRequiredConfiguredSessions);
		}
		if (settings != null) {
			Iterator<SessionID> cfgIt = settings.sectionIterator();
			while (cfgIt.hasNext()) {
				SessionID cfgSid = cfgIt.next();
				log.info("Session config {}: effective LogonDelay={}, LogonDelayinSecs={}",
						cfgSid, logonDelayEffective(cfgSid), logonDelaySecsEffective(cfgSid));
			}
		}
		if (sessionTimeoutRequiredFromConfig && sessionTimeoutSecondsFromConfig <= 0) {
			log.warn("SessionTimeoutRequired=True but SessionTimeoutSeconds is missing or <= 0 — wall-clock session timeout disabled.");
		}
		if (!logonDelayFromConfig && logonDelaySecsFromConfig > 0) {
			log.info("LogonDelay=N: LogonDelayinSecs={} is ignored (delay applies only when LogonDelay=Y).", logonDelaySecsFromConfig);
		}
		log.info("Config at startup ({}): LogonRequired={}, LogonDelay={}, LogonDelayinSecs={}{}, HeartBeat_Required={}, HeartBtDelay={}, HeartBtDelayTime={}, ResponseMsgDelay={}, ResponseMsgDelayTime={}, SendMatchStatusAck={}, MatchStatusAckDelaySecs={}, SessionTimeoutRequired={}, SessionTimeoutSeconds={}, isLogoutRequiredatSessionTimeout={}",
			simulatorRoleFromConfig, logonRequiredFromConfig, logonDelayFromConfig,
			logonDelayFromConfig ? logonDelaySecsFromConfig : 0,
			logonDelayFromConfig ? "" : " (inactive, LogonDelay=N)",
			heartBeatRequiredFromConfig, heartBtDelayFromConfig, heartBtDelayTimeFromConfig,
			responseMsgDelayFromConfig, responseMsgDelayTimeFromConfig,
			sendMatchStatusAckFromConfig, matchStatusAckDelaySecsFromConfig,
			sessionTimeoutRequiredFromConfig, sessionTimeoutSecondsFromConfig, isLogoutRequiredAtSessionTimeoutFromConfig);
		String logonSecsLine = simulatorRoleFromConfig + " LogonDelayinSecs from config = "
				+ (logonDelayFromConfig ? String.valueOf(logonDelaySecsFromConfig) : logonDelaySecsFromConfig + " (ignored, LogonDelay=N)");
		log.info(logonSecsLine);
		if (twoPartyMatchEnabled()) {
			log.info("Secondary two-gateway match: JPMS and JPMB dealer reports are compared; SPMA/CAMA/TSMA is sent to JPMS only (JPMB Match Status suppressed for now).");
		}
		System.out.println(logonSecsLine);
		if (configResourceName != null) {
			dumpConfigToConsoleAndLog(configResourceName);
		}
		// initializeValidOrderTypes(settings);
		// initializeMarketDataProvider(settings);
		// alwaysFillLimitOrders = settings.isSetting(ALWAYS_FILL_LIMIT_KEY) &&
		// settings.getBool(ALWAYS_FILL_LIMIT_KEY);
		//System.out.println("WizFixSimlatorVersion 5");
		//log.info("WizFixSimlatorVersion ["+5+"]");	
		
		if (traceNotAvailableFromConfig) {
			log.info("TraceNotAvailable Task started on " + new Date());
			TimerTask repeatedTask = new TimerTask() {
				public void run() {
					if (traceNotAvailable) {
						traceNotAvailable = false;
						log.info("TraceNotAvailable flag set to [false] ");
					} else {
						traceNotAvailable = true;
						log.info("TraceNotAvailable flag set to [true] ");
					}
				}
			};
			Timer timer = new Timer("Timer");
			long delay = 1000L;
			long period = 1000L * traceNotAvailableIntervelFromConfig;
			timer.scheduleAtFixedRate(repeatedTask, delay, period);
		}
	}

	/**
	 * @param messageHandler
	 */
	public WizFixApplication(Object messageHandler) {
		super(messageHandler);
		this.simulatorRoleFromConfig = "Primary";
		this.logonRequiredFromConfig = true;
		this.logonDelayFromConfig = false;
		this.logonDelaySecsFromConfig = 0;
		this.heartBeatRequiredFromConfig = true;
		this.heartBtDelayFromConfig = false;
		this.heartBtDelayCountFromConfig = 0;
		this.heartBtDelayTimeFromConfig = 0;
		this.traceNotAvailableFromConfig = false;
		this.traceNotAvailableIntervelFromConfig = 120;
		this.responseMsgDelayFromConfig = false;
		this.responseMsgDelayTimeFromConfig = 0;
		this.sendMatchStatusAckFromConfig = true;
		this.matchStatusAckDelaySecsFromConfig = 0;
		this.sessionTimeoutRequiredFromConfig = false;
		this.sessionTimeoutSecondsFromConfig = 0;
		this.isLogoutRequiredAtSessionTimeoutFromConfig = true;
		this.logonRejectRequiredConfiguredSessions = Collections.emptySet();
		this.compliancePipeline = new CompliancePipeline();
	}
	
	public void onCreate(SessionID arg0) {
		clearLogonDelayState(arg0);
		pendingHeartbeatResponseSessions.remove(arg0);
		bumpSessionEpoch(arg0);
		lastInboundMs.put(arg0, System.currentTimeMillis());
	}

	public void onLogon(SessionID arg0) {
		clearLogonDelayState(arg0);
		lastInboundMs.put(arg0, System.currentTimeMillis());
		scheduleSessionWallClockTimeout(arg0);
	}

	public void onLogout(SessionID arg0) {
		cancelSessionWallClockTimeout(arg0);
		clearLogonDelayState(arg0);
		pendingHeartbeatResponseSessions.remove(arg0);
		heartbeatDelayAppMessageQueue.remove(arg0);
		// Stop Delayed AE flood + free session for gateway reconnect Logon (QFJ rejects new Logon while still logged on).
		cancelPendingDelayedResponses(arg0, "onLogout");
		bumpSessionEpoch(arg0);
		lastInboundMs.remove(arg0);
	}

	private void bumpSessionEpoch(SessionID sid) {
		if (sid == null) {
			return;
		}
		sessionEpoch.computeIfAbsent(sid, k -> new AtomicLong(0)).incrementAndGet();
	}

	private long currentSessionEpoch(SessionID sid) {
		return sessionEpoch.computeIfAbsent(sid, k -> new AtomicLong(0)).get();
	}

	private void cancelPendingDelayedResponses(SessionID sid, String reason) {
		if (sid == null) {
			return;
		}
		ConcurrentLinkedQueue<ScheduledFuture<?>> q = pendingDelayedResponses.remove(sid);
		if (q == null || q.isEmpty()) {
			return;
		}
		int n = 0;
		ScheduledFuture<?> f;
		while ((f = q.poll()) != null) {
			if (f.cancel(false)) {
				n++;
			}
		}
		if (n > 0) {
			log.info("Cancelled {} pending ResponseMsgDelay AE task(s) for {} ({})", n, sid, reason);
		}
	}

	/** Force-disconnect a zombie logged-on session so the gateway's next Logon is accepted (not closed as duplicate). */
	private void disconnectStaleSessionIfNeeded(SessionID sid, String reason) {
		Session s = Session.lookupSession(sid);
		if (s == null || !s.isLoggedOn()) {
			return;
		}
		Long last = lastInboundMs.get(sid);
		long idleMs = (last == null) ? Long.MAX_VALUE : (System.currentTimeMillis() - last);
		if (idleMs < STALE_INBOUND_DISCONNECT_MS) {
			return;
		}
		log.warn("Disconnecting stale session {} (no inbound for {}ms) — {} so gateway reconnect Logon can succeed",
				sid, idleMs == Long.MAX_VALUE ? "unknown" : idleMs, reason);
		cancelPendingDelayedResponses(sid, "stale-disconnect");
		bumpSessionEpoch(sid);
		try {
			s.disconnect("Stale session: no inbound from initiator (" + reason + ")", false);
		} catch (Exception e) {
			log.warn("Failed to disconnect stale session {}: {}", sid, e.getMessage());
		}
	}

	/** Clear LogonDelay pending state for this session (handles SessionID field-order mismatches). */
	private void clearLogonDelayState(SessionID sid) {
		if (sid == null) {
			return;
		}
		pendingLogonResponseSessions.remove(sid);
		logonWireDelayUntilMs.remove(sid);
		pendingLogonResponseSessions.removeIf(k -> sessionIdsFixEquivalent(k, sid));
		logonWireDelayUntilMs.keySet().removeIf(k -> sessionIdsFixEquivalent(k, sid));
	}

	/**
	 * Emit session-level Reject (MsgType 3) for the initiator's Logon. QuickFIX/J's {@link Session#send(Message)} uses
	 * {@code sendRaw}, which does not transmit 35=3 until the session is logged on, so the engine would never send this
	 * reject during failed logon. We mirror {@code Session.generateReject(Message, String)} and push the formatted string
	 * through {@code Session.send(String)}, then advance the sender sequence in the store.
	 *
	 * @return true if the FIX string was handed to the session transport
	 */
	private boolean sendSessionLevelRejectForIncomingLogon(SessionID sessionID, Message incomingLogon, String rejectText)
			throws FieldNotFound {
		Session session = Session.lookupSession(sessionID);
		if (session == null) {
			log.warn("sendSessionLevelRejectForIncomingLogon: no Session for {}", sessionID);
			return false;
		}
		String beginString = sessionID.getBeginString();
		Message reject = new DefaultMessageFactory().create(beginString, MsgType.REJECT);
		reject.reverseRoute(incomingLogon.getHeader());
		int refSeq = incomingLogon.getHeader().getInt(MsgSeqNum.FIELD);
		reject.setInt(RefSeqNum.FIELD, refSeq);
		reject.setString(RefMsgType.FIELD, MsgType.LOGON);
		reject.setInt(SessionRejectReason.FIELD, SessionRejectReason.OTHER);
		reject.setString(Text.FIELD, rejectText);

		int seq = session.getExpectedSenderNum();
		reject.getHeader().setInt(MsgSeqNum.FIELD, seq);
		reject.getHeader().setField(new SendingTime());

		final String fixString;
		try {
			fixString = reject.toString();
		} catch (Exception e) {
			log.warn("Failed to build session Reject message: {}", e.getMessage());
			return false;
		}

		try {
			Method sendString = Session.class.getDeclaredMethod("send", String.class);
			sendString.setAccessible(true);
			Object ok = sendString.invoke(session, fixString);
			if (ok instanceof Boolean && !((Boolean) ok)) {
				log.warn("Session.send(String) returned false for session-level Reject");
				return false;
			}
		} catch (Exception e) {
			log.warn("Failed to emit session Reject on wire: {}", e.getMessage());
			return false;
		}

		try {
			session.setNextSenderMsgSeqNum(seq + 1);
		} catch (Exception e) {
			log.warn("Failed to persist next sender seq after Reject: {}", e.getMessage());
		}
		log.info("Sent session-level Reject (35=3) for incoming Logon RefSeqNum={}, outgoing MsgSeqNum={}", refSeq, seq);
		return true;
	}
		
	public void fromAdmin(Message arg0, SessionID arg1) throws FieldNotFound, IncorrectDataFormat, IncorrectTagValue, RejectLogon {
		lastInboundMs.put(arg1, System.currentTimeMillis());
		String msgType = null;
		try { msgType = arg0.getHeader().getField(new MsgType()).getValue(); } catch (FieldNotFound ignored) { }

		// Reject Logon before pending-delay handling so LogOnRejectRequired=Y always applies to that session.
		if ("A".equals(msgType) && logonRequiredEffective(arg1) && logOnRejectRequiredForSession(arg1)) {
			log.warn("{}: LogOnRejectRequired=Y — rejecting Logon for session {}", simulatorRoleFromConfig, arg1);
			String reason = "Logon rejected (LogOnRejectRequired=Y for this session)";
			boolean rejectOnWire = sendSessionLevelRejectForIncomingLogon(arg1, arg0, reason);
			// QFJ does not transmit 35=3 via Session.send(Message) before logon; we use send(String). If that failed, send Logout (35=5).
			throw new RejectLogon(reason, !rejectOnWire, -1);
		}

		if (pendingHeartbeatResponseSessions.contains(arg1) && !"A".equals(msgType)) {
			log.info("Ignoring admin message until we send Heartbeat back to initiator: [ {} ]", arg0.toString());
			return;
		}
		if (pendingLogonResponseSessions.contains(arg1)) {
			if ("A".equals(msgType)) {
				log.warn("Inbound Logon while LogonDelay still pending for {} — gateway retry/reconnect; clearing pending and processing this Logon",
						arg1);
				pendingLogonResponseSessions.remove(arg1);
			} else {
				log.info("Ignoring admin message until we send Logon back to initiator: [ {} ]", arg0.toString());
				return;
			}
		}
		if (!logonRequiredEffective(arg1)) {
			log.info("Picked message from initiator: [ {} ]. Since we configured LogonRequired=N, not sending any response to initiator.", arg0.toString());
			if ("A".equals(msgType)) {
				String reason = "LogonRequired=N: simulator does not send Logon";
				boolean rejectOnWire = sendSessionLevelRejectForIncomingLogon(arg1, arg0, reason);
				throw new RejectLogon(reason, !rejectOnWire, -1);
			}
			return;
		}
		if ("A".equals(msgType)) {
			boolean delayOn = logonDelayEffective(arg1);
			int logonDelaySecs = logonDelaySecsEffective(arg1);
			if (delayOn) {
				log.info("Logon for {}: LogonDelay=Y, LogonDelayinSecs={} (active)", arg1, logonDelaySecs);
			} else {
				log.info("Logon for {}: LogonDelay=N — LogonDelayinSecs ignored (immediate Logon)", arg1);
			}
			if (logonDelayFromConfig && !delayOn) {
				log.warn("LogonDelay=Y in [default] but effective LogonDelay=N for {} — [session] has LogonDelay=N; remove it on [session] to use [default], or set LogonDelay=Y on that session.", arg1);
			}
			if (delayOn && logonDelaySecs > 0) {
				pendingLogonResponseSessions.add(arg1);
				long untilMs = System.currentTimeMillis() + logonDelaySecs * 1000L;
				logonWireDelayUntilMs.put(arg1, untilMs);
				log.warn("LogonDelay=Y: {}s delay scheduled for {} (outbound Logon held in toAdmin until {}); gateway LogonTimeout must be > {}s (recommend >= {}s)",
						logonDelaySecs, arg1, untilMs, logonDelaySecs, logonDelaySecs + 10);
			}
			// On receiving Logon: align sequence so engine sends correct 789 and we accept initiator's next message.
			// QuickFIX/J engine sends 789 = getNextTargetMsgSeqNum() + 1, then increments store. So we set store to
			// logonMsgSeqNum (the seq we just received); engine will send 789=logonMsgSeqNum+1 and incr store to that.
			try {
				int logonMsgSeqNum = arg0.getHeader().getField(new MsgSeqNum()).getValue();
				Session session = Session.lookupSession(arg1);
				if (session == null) {
					log.warn("Logon(34={}): session not found for {}; cannot set expected seq to {} (may cause 'expecting N but received {}').", logonMsgSeqNum, arg1, logonMsgSeqNum + 1, logonMsgSeqNum);
					return;
				}
				// Set next expected to the Logon's MsgSeqNum so engine sends 789 = logonMsgSeqNum+1 (never 0)
				int storeNextTarget = Math.max(1, logonMsgSeqNum);
				int nextSender = -1;
				int initiatorExpectedFromUs = -1;
				boolean initiatorBehindAligned = false;
				SessionSequenceFromDB.SessionSequence dbSeq = null;

				// 1) Load shared TRACE_FIX_SESSIONS first (Primary/Secondary failover). Previously we applied initiator 789
				//    before DB and skipped the DB block when 789 set nextSender>=1 — wrong: Secondary's file store starts at 1
				//    but outgoing_seqnum must continue from the shared JDBC store after Primary handled the session.
				SessionSequenceFromDB loader = sessionSequenceFromDB;
				if (loader != null) {
					dbSeq = loader.getSessionSequence(arg1);
					if (dbSeq != null) {
						nextSender = dbSeq.outgoingSeqNum;
						log.info("Logon: DB outgoing_seqnum={} incoming_seqnum={} for {} (shared store / failover).",
								dbSeq.outgoingSeqNum, dbSeq.incomingSeqNum, arg1);
					}
				}

				// 2) Initiator may send 789 on Logon = next seq they expect from us (merge up for failover; cap down below)
				try {
					initiatorExpectedFromUs = arg0.getField(new NextExpectedMsgSeqNum()).getValue();
					int hint = Math.max(1, initiatorExpectedFromUs);
					if (nextSender < 1) {
						nextSender = hint;
					} else {
						nextSender = Math.max(nextSender, hint);
					}
					log.info("Logon(789={}): next sender after DB/789 merge = {}", initiatorExpectedFromUs, nextSender);
				} catch (FieldNotFound e) {
					// optional on Logon
				}

				if (dbSeq != null) {
					// Initiator is behind (e.g. reconnected with lower seq): align so we don't exceed their position
					if ((logonMsgSeqNum + 1) < nextSender) {
						nextSender = Math.max(1, logonMsgSeqNum + 1);
						initiatorBehindAligned = true;
						log.info("Logon(34={}): initiator behind; aligning next sender to {} so first message to initiator is not higher (avoid 'expecting N but received 154').",
								logonMsgSeqNum, nextSender);
					}
					if (logonMsgSeqNum > dbSeq.incomingSeqNum) {
						boolean recoverGap = getBoolSetting(arg1, "RecoverInboundGapOnLogon", true);
						if (recoverGap && dbSeq.incomingSeqNum >= 1) {
							// Correct FIX recovery: keep expected inbound at the DB's next-expected so the engine
							// treats this Logon as a gap and drives recovery — sends 789=expected (with
							// EnableNextExpectedMsgSeqNum=Y) and/or ResendRequest(BeginSeqNo=expected, 0) — instead of
							// silently skipping the missing messages by jumping expected inbound to the Logon seq.
							storeNextTarget = dbSeq.incomingSeqNum;
							log.warn("Logon(34={}): inbound gap {}..{} — RecoverInboundGapOnLogon=Y: keeping expected inbound at {} so engine recovers missing messages via 789/ResendRequest (NOT skipping). Set RecoverInboundGapOnLogon=N to skip instead.",
									logonMsgSeqNum, dbSeq.incomingSeqNum, logonMsgSeqNum - 1, storeNextTarget);
						} else {
							log.info("Logon(34={}): sequence numbers were missing (DB had expected {}); gap {}..{} — RecoverInboundGapOnLogon=N: skipping to Logon seq (missing messages NOT requested).",
									logonMsgSeqNum, dbSeq.incomingSeqNum, dbSeq.incomingSeqNum, logonMsgSeqNum - 1);
						}
					}
					if (dbSeq.incomingSeqNum > logonMsgSeqNum + 1) {
						log.debug("Logon(34={}): DB had expected {}; setting store so 789={} (initiator's next accepted).",
								logonMsgSeqNum, dbSeq.incomingSeqNum, logonMsgSeqNum + 1);
					}
					log.debug("Logon: DB incoming_seqnum={}, outgoing_seqnum={}, next sender after merge = {}",
							dbSeq.incomingSeqNum, dbSeq.outgoingSeqNum, nextSender);
				}

				// Start of day: no session row for current date (creation_time not today in SessionDateZone) → fresh day → first message to initiator is 34=1
				if (nextSender < 1) {
					nextSender = 1;
					log.info("Logon: fresh day (no session row in DB for current date); first message to initiator will be 34=1.");
				}
				// 3) Merge engine next sender; ignore stale in-memory/Jdbc refresh one step above Logon(34) on restart
				int fromEngine = getNextSenderMsgSeqNumFromSession(session);
				if (fromEngine >= 1) {
					int merged = Math.max(nextSender, fromEngine);
					if (!initiatorBehindAligned && merged > logonMsgSeqNum + 1) {
						log.debug("Logon: ignoring engine next sender {} > Logon(34={})+1 (stale after restart).", merged, logonMsgSeqNum);
						merged = Math.max(nextSender, logonMsgSeqNum + 1);
					}
					if (merged != nextSender) {
						log.debug("Logon: raised next sender from {} to {} (engine merge).", nextSender, merged);
					}
					nextSender = merged;
				}
				// Never send lower than what initiator last said they expected (from previous Logout 58)
				Integer lastExpected = lastExpectedFromUsBySession.get(arg1);
				if (lastExpected != null && lastExpected > nextSender) {
					log.info("Logon: using last expected-from-us {} (from previous Logout 58) instead of {} so initiator does not reject.", lastExpected, nextSender);
					nextSender = lastExpected;
				}
				// Stale DB/engine one high after shutdown: reply Logon(34=M) not M+1 when initiator sent Logon(M)
				if (initiatorExpectedFromUs >= 1 && nextSender > initiatorExpectedFromUs) {
					log.info("Logon(789={}): aligning next sender from {} to {} (avoid skipped outbound seq).",
							initiatorExpectedFromUs, nextSender, initiatorExpectedFromUs);
					nextSender = initiatorExpectedFromUs;
				} else if (!initiatorBehindAligned && nextSender > logonMsgSeqNum) {
					log.info("Logon(34={}): aligning next sender from {} to {} (initiator Logon seq is our next outbound after reconnect).",
							logonMsgSeqNum, nextSender, logonMsgSeqNum);
					nextSender = logonMsgSeqNum;
				}

				session.setNextTargetMsgSeqNum(storeNextTarget);
				log.debug("Logon(34={}): set expected inbound to {} (engine sends 789 accordingly); store/DB updated.", logonMsgSeqNum, storeNextTarget);
				try {
					session.setNextSenderMsgSeqNum(nextSender);
					log.info("Logon: set next sender seq to {} (TRACE_FIX_SESSIONS / 789 / engine max — shared across Primary/Secondary when UseJdbcStore=Y).", nextSender);
				} catch (Exception e) {
					log.warn("Could not set next sender seq after Logon: {}", e.getMessage());
				}
			} catch (Exception e) {
				log.warn("Could not set sequence after Logon: {}", e.getMessage());
			}
		}
		log.info("Recieved Admin message from Gateway :: "+arg0.toString());
		logIncomingMessageTags(arg0);

		// On full SequenceReset (35=4): reset our max sequence to NewSeqNo (engine sets expected incoming); send next from NewSeqNo+1 (no hardcoded values).
		if ("4".equals(msgType)) {
			try {
				int newSeqNo = arg0.getField(new NewSeqNo()).getValue();
				boolean gapFill = false;
				try {
					gapFill = arg0.getField(new GapFillFlag()).getValue();
				} catch (FieldNotFound ignored) { }
				if (!gapFill) {
					Session session = Session.lookupSession(arg1);
					if (session != null) {
						int nextSender = Math.max(1, newSeqNo + 1);
						try {
							session.setNextSenderMsgSeqNum(nextSender);
							log.info("SequenceReset(36={}): set next outgoing seq to {} (NewSeqNo+1, never 0); DB updated via store.", newSeqNo, nextSender);
						} catch (Exception e) {
							log.warn("Failed to set next sender seq to {} after SequenceReset(36={}): {}", nextSender, newSeqNo, e.getMessage());
						}
					}
				}
			} catch (FieldNotFound e) {
				log.warn("SequenceReset received but NewSeqNo(36) not found: {}", e.getMessage());
			}
		}

		// On Logout (35=5): if initiator says "expecting N but received M", set session next sender to N so store/DB has N and we send N (this response and next connection).
		if ("5".equals(msgType)) {
			boolean didExpectingFix = false;
			try {
				String text58 = arg0.getField(new Text()).getValue();
				if (text58 != null && text58.matches(".*expecting\\s+(\\d+)\\s+but received\\s+\\d+.*")) {
					java.util.regex.Matcher m = java.util.regex.Pattern.compile("expecting\\s+(\\d+)\\s+but received\\s+\\d+").matcher(text58);
					if (m.find()) {
						int expectedFromUs = Integer.parseInt(m.group(1));
						if (expectedFromUs >= 1) {
							didExpectingFix = true;
							lastExpectedFromUsBySession.put(arg1, expectedFromUs);
							Session session = Session.lookupSession(arg1);
							if (session != null) {
								try {
									session.setNextSenderMsgSeqNum(expectedFromUs);
									log.info("Logout(58): auto-fix — set next sender to {} so initiator receives expected sequence (store/DB updated).", expectedFromUs);
								} catch (Exception e) {
									log.warn("Could not set next sender to {}: {}", expectedFromUs, e.getMessage());
								}
							}
							SessionSequenceFromDB loader = sessionSequenceFromDB;
							if (loader != null) {
								loader.updateOutgoingSeqNum(arg1, expectedFromUs);
							}
						}
					}
				}
			} catch (Exception e) {
				log.debug("Could not parse Logout 58 for auto-fix: {}", e.getMessage());
			}
			// When initiator sends Logout (any), persist engine next sender (JdbcStore outgoing_seqnum = next to assign, not last+1)
			if (!didExpectingFix && sessionSequenceFromDB != null) {
				Session session = Session.lookupSession(arg1);
				int nextToPersist = -1;
				if (session != null) {
					nextToPersist = getNextSenderMsgSeqNumFromSession(session);
				}
				if (nextToPersist < 1) {
					SessionSequenceFromDB.SessionSequence dbSeq = sessionSequenceFromDB.getSessionSequence(arg1);
					if (dbSeq != null) {
						nextToPersist = dbSeq.outgoingSeqNum;
					}
				}
				if (nextToPersist >= 1) {
					sessionSequenceFromDB.updateOutgoingSeqNum(arg1, nextToPersist);
					log.debug("Logout received: persisted next sender {} for {} so next Logon uses 34={}.", nextToPersist, arg1, nextToPersist);
				}
			}
		}
	}
	
	public void toAdmin(Message arg0, SessionID arg1) {
		try {
			String msgType = arg0.getHeader().getField(new MsgType()).getValue();
			if ("A".equals(msgType)) {
				if (!logonRequiredEffective(arg1)) {
					clearLogonDelayState(arg1);
					log.info("LogonRequired=N: not sending any response (Logon) to initiator for session {}", arg1);
					throwDoNotSend();
				}
				waitForLogonWireDelay(arg1);
				clearLogonDelayState(arg1);
			}
			if ("0".equals(msgType)) {
				pendingHeartbeatResponseSessions.remove(arg1);
				if (!heartBeatRequiredEffective(arg1)) {
					log.info("HeartBeat_Required=N: not sending Heartbeat to initiator for session {}", arg1);
					throwDoNotSend();
				}
				if (heartBeatRequiredEffective(arg1) && heartBtDelayEffective(arg1)) {
					int secs = heartBtDelayTimeEffective(arg1);
					if (secs > 0) {
						pendingHeartbeatResponseSessions.add(arg1);
						log.warn("HeartBtDelay=Y: waiting {}s before sending Heartbeat. App messages (trades) are queued and will be reported after delay.", secs);
						try {
							Thread.sleep(secs * 1000L);
						} catch (InterruptedException e) {
							Thread.currentThread().interrupt();
							pendingHeartbeatResponseSessions.remove(arg1);
							log.warn("Heartbeat delay interrupted");
						}
						pendingHeartbeatResponseSessions.remove(arg1);
						log.info("HeartBtDelay: {}s elapsed, sending Heartbeat to initiator for session {}", secs, arg1);
						// Run queue processing after this callback returns so Heartbeat is sent first, then SPEN (avoids sending from inside toAdmin).
						final SessionID sessionIdForQueue = arg1;
						heartbeatDelayQueueExecutor.execute(() -> processQueuedAppMessagesAfterHeartbeatDelay(sessionIdForQueue));
					}
				}
			}
			// When we (simulator) send a full SequenceReset (35=4): set our next sender to NewSeqNo+1 so the next message we send uses that value (no hardcoded values).
			if ("4".equals(msgType)) {
				try {
					int newSeqNo = arg0.getField(new NewSeqNo()).getValue();
					boolean gapFill = false;
					try {
						gapFill = arg0.getField(new GapFillFlag()).getValue();
					} catch (FieldNotFound ignored) { }
					if (!gapFill) {
						Session session = Session.lookupSession(arg1);
						if (session != null) {
							int nextSender = Math.max(1, newSeqNo + 1);
							try {
								session.setNextSenderMsgSeqNum(nextSender);
								log.info("Sending SequenceReset(36={}): set next outgoing seq to {} (NewSeqNo+1, never 0); DB updated via store.", newSeqNo, nextSender);
							} catch (Exception e) {
								log.warn("Failed to set next sender seq to {} when sending SequenceReset(36={}): {}", nextSender, newSeqNo, e.getMessage());
							}
						}
					}
				} catch (FieldNotFound e) {
					log.warn("Sending SequenceReset but NewSeqNo(36) not found: {}", e.getMessage());
				}
			}
			crack(arg0, arg1);
		} catch (Exception e) {
			log.error(e.getMessage(), e);
		}
	}

	/** Throws DoNotSend without declaring it (Application.toAdmin does not declare throws DoNotSend). */
	@SuppressWarnings("unchecked")
	private static void throwDoNotSend() {
		throw (RuntimeException) (Throwable) new DoNotSend();
	}

	private boolean getBoolSetting(SessionID sessionID, String key, boolean defaultValue) {
		if (settings == null) {
			return defaultValue;
		}
		try {
			if (sessionID != null) {
				if (settings.isSetting(sessionID, key)) {
					return settings.getBool(sessionID, key);
				}
				SessionID swapped = swapSessionSenderTarget(sessionID);
				if (settings.isSetting(swapped, key)) {
					return settings.getBool(swapped, key);
				}
				Iterator<SessionID> it = settings.sectionIterator();
				while (it.hasNext()) {
					SessionID cfg = it.next();
					if (sessionIdsFixEquivalent(cfg, sessionID) && settings.isSetting(cfg, key)) {
						return settings.getBool(cfg, key);
					}
				}
			}
			if (settings.isSetting(key)) {
				return settings.getBool(key);
			}
		} catch (Exception ignored) {
			// fall through
		}
		return defaultValue;
	}

	/**
	 * Collect {@code [session]} blocks with LogOnRejectRequired=Y at startup (reliable config keys on parsed SessionIDs).
	 */
	private static Set<SessionID> loadLogonRejectRequiredSessionIds(SessionSettings settings) throws ConfigError, FieldConvertError {
		Set<SessionID> out = new HashSet<>();
		Iterator<SessionID> it = settings.sectionIterator();
		while (it.hasNext()) {
			SessionID sid = it.next();
			try {
				if (settings.isSetting(sid, "LogOnRejectRequired") && settings.getBool(sid, "LogOnRejectRequired"))
					out.add(sid);
			} catch (Exception e) {
				log.debug("LogOnRejectRequired skip {}: {}", sid, e.getMessage());
			}
		}
		return out;
	}

	private static String normSessionPart(String s) {
		if (s == null || s.isEmpty())
			return "";
		if (SessionID.NOT_SET.equals(s))
			return "";
		return s;
	}

	/** True if both IDs identify the same FIX session (handles NOT_SET vs empty and field alignment). */
	private static boolean sessionIdsFixEquivalent(SessionID a, SessionID b) {
		if (a == null || b == null)
			return false;
		return Objects.equals(a.getBeginString(), b.getBeginString())
				&& Objects.equals(normSessionPart(a.getSenderCompID()), normSessionPart(b.getSenderCompID()))
				&& Objects.equals(normSessionPart(a.getTargetCompID()), normSessionPart(b.getTargetCompID()))
				&& Objects.equals(normSessionPart(a.getSenderSubID()), normSessionPart(b.getSenderSubID()))
				&& Objects.equals(normSessionPart(a.getTargetSubID()), normSessionPart(b.getTargetSubID()))
				&& Objects.equals(normSessionPart(a.getSenderLocationID()), normSessionPart(b.getSenderLocationID()))
				&& Objects.equals(normSessionPart(a.getTargetLocationID()), normSessionPart(b.getTargetLocationID()))
				&& Objects.equals(normSessionPart(a.getSessionQualifier()), normSessionPart(b.getSessionQualifier()));
	}

	/** Swap sender/target halves (some stacks use initiator-first SessionID vs acceptor config order). */
	private static SessionID swapSessionSenderTarget(SessionID sid) {
		return new SessionID(sid.getBeginString(),
				sid.getTargetCompID(), sid.getTargetSubID(), sid.getTargetLocationID(),
				sid.getSenderCompID(), sid.getSenderSubID(), sid.getSenderLocationID(),
				sid.getSessionQualifier());
	}

	private static boolean matchesLogonRejectConfigured(SessionID runtime, Set<SessionID> configured) {
		if (runtime == null || configured.isEmpty())
			return false;
		if (configured.contains(runtime))
			return true;
		for (SessionID cfg : configured) {
			if (sessionIdsFixEquivalent(cfg, runtime))
				return true;
		}
		SessionID swapped = swapSessionSenderTarget(runtime);
		if (configured.contains(swapped))
			return true;
		for (SessionID cfg : configured) {
			if (sessionIdsFixEquivalent(cfg, swapped))
				return true;
		}
		return false;
	}

	/**
	 * Per-[session] LogOnRejectRequired=Y: reject incoming Logon for that session only. Uses startup session list plus
	 * normalized SessionID match so lookup works when runtime SessionID is not the same object as the config section key.
	 */
	private boolean logOnRejectRequiredForSession(SessionID sid) {
		if (sid == null)
			return false;
		if (matchesLogonRejectConfigured(sid, logonRejectRequiredConfiguredSessions))
			return true;
		if (settings == null)
			return false;
		try {
			if (settings.isSetting(sid, "LogOnRejectRequired"))
				return settings.getBool(sid, "LogOnRejectRequired");
		} catch (Exception e) {
			log.trace("LogOnRejectRequired: {}", e.getMessage());
		}
		return false;
	}

	private int getIntSetting(SessionID sessionID, String key, int defaultValue) {
		if (settings == null) {
			return defaultValue;
		}
		try {
			if (sessionID != null) {
				if (settings.isSetting(sessionID, key)) {
					return (int) settings.getLong(sessionID, key);
				}
				SessionID swapped = swapSessionSenderTarget(sessionID);
				if (settings.isSetting(swapped, key)) {
					return (int) settings.getLong(swapped, key);
				}
				Iterator<SessionID> it = settings.sectionIterator();
				while (it.hasNext()) {
					SessionID cfg = it.next();
					if (sessionIdsFixEquivalent(cfg, sessionID) && settings.isSetting(cfg, key)) {
						return (int) settings.getLong(cfg, key);
					}
				}
			}
			if (settings.isSetting(key)) {
				return (int) settings.getLong(key);
			}
		} catch (Exception ignored) {
			// fall through
		}
		return defaultValue;
	}

	private boolean logonRequiredEffective(SessionID sid) {
		return getBoolSetting(sid, "LogonRequired", logonRequiredFromConfig);
	}

	private boolean logonDelayEffective(SessionID sid) {
		return getBoolSetting(sid, "LogonDelay", logonDelayFromConfig);
	}

	/**
	 * Blocks in toAdmin until LogonDelayinSecs has elapsed since inbound Logon (wire send point).
	 * QuickFIX/J always calls toAdmin for outbound Logon before transmit; DoNotSend does not work for admin messages.
	 */
	private void waitForLogonWireDelay(SessionID sid) {
		Long untilMs = null;
		if (sid != null) {
			untilMs = logonWireDelayUntilMs.remove(sid);
			if (untilMs == null) {
				for (Map.Entry<SessionID, Long> e : logonWireDelayUntilMs.entrySet()) {
					if (sessionIdsFixEquivalent(e.getKey(), sid)) {
						untilMs = logonWireDelayUntilMs.remove(e.getKey());
						break;
					}
				}
			}
		}
		if (untilMs == null) {
			return;
		}
		long waitMs = untilMs - System.currentTimeMillis();
		if (waitMs <= 0) {
			log.info("LogonDelay: delay already elapsed for {} — sending Logon on wire now", sid);
			return;
		}
		log.warn("LogonDelay=Y: waiting {}ms in toAdmin before sending Logon on wire for {}", waitMs, sid);
		long start = System.currentTimeMillis();
		try {
			Thread.sleep(waitMs);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			log.warn("LogonDelay: wait interrupted for {} after {}ms — sending Logon on wire now", sid, System.currentTimeMillis() - start);
		}
		log.info("LogonDelay: waited {}ms — sending Logon on wire for {}", System.currentTimeMillis() - start, sid);
	}

	/** Seconds to wait before Logon response; 0 when LogonDelay=N (LogonDelayinSecs is not used). */
	private int logonDelaySecsEffective(SessionID sid) {
		if (!logonDelayEffective(sid)) {
			return 0;
		}
		return Math.max(0, getIntSetting(sid, "LogonDelayinSecs", logonDelaySecsFromConfig));
	}

	private boolean heartBeatRequiredEffective(SessionID sid) {
		return getBoolSetting(sid, "HeartBeat_Required", heartBeatRequiredFromConfig);
	}

	private boolean heartBtDelayEffective(SessionID sid) {
		return getBoolSetting(sid, "HeartBtDelay", heartBtDelayFromConfig);
	}

	private int heartBtDelayCountEffective(SessionID sid) {
		return getIntSetting(sid, "HeartBtDelayCount", heartBtDelayCountFromConfig);
	}

	private int heartBtDelayTimeEffective(SessionID sid) {
		return getIntSetting(sid, "HeartBtDelayTime", heartBtDelayTimeFromConfig);
	}

	private boolean responseMsgDelayEffective(SessionID sid) {
		return getBoolSetting(sid, "ResponseMsgDelay", responseMsgDelayFromConfig);
	}

	private int responseMsgDelayTimeEffective(SessionID sid) {
		return getIntSetting(sid, "ResponseMsgDelayTime", responseMsgDelayTimeFromConfig);
	}

	private static boolean readSendMatchStatusAck(SessionSettings s) {
		try {
			if (s == null || !s.isSetting("SendMatchStatusAck")) {
				return true;
			}
			return s.getBool("SendMatchStatusAck");
		} catch (Exception e) {
			return true;
		}
	}

	private static int readMatchStatusAckDelaySecs(SessionSettings s) {
		try {
			if (s == null || !s.isSetting("MatchStatusAckDelaySecs")) {
				return 0;
			}
			return Math.max(0, Integer.parseInt(s.getString("MatchStatusAckDelaySecs").trim()));
		} catch (Exception e) {
			return 0;
		}
	}

	private boolean sendMatchStatusAckEffective(SessionID sid) {
		return getBoolSetting(sid, "SendMatchStatusAck", sendMatchStatusAckFromConfig);
	}

	private int matchStatusAckDelaySecsEffective(SessionID sid) {
		return Math.max(0, getIntSetting(sid, "MatchStatusAckDelaySecs", matchStatusAckDelaySecsFromConfig));
	}

	/** Require key in config; throw ConfigError if missing. No defaults. */
	private static String requireStringFromDefault(SessionSettings s, String key) throws ConfigError {
		if (s == null || !s.isSetting(key))
			throw new ConfigError("Missing required key in config: " + key);
		return s.getString(key);
	}
	private static boolean requireBoolFromDefault(SessionSettings s, String key) throws ConfigError, FieldConvertError {
		if (s == null || !s.isSetting(key))
			throw new ConfigError("Missing required key in config: " + key);
		return s.getBool(key);
	}
	private static int requireIntFromDefault(SessionSettings s, String key) throws ConfigError, FieldConvertError {
		if (s == null || !s.isSetting(key))
			throw new ConfigError("Missing required key in config: " + key);
		return (int) s.getLong(key);
	}

	/** SessionTimeoutRequired: True/False (Boolean.parseBoolean). Optional in [default]; missing = false. */
	private static boolean readSessionTimeoutRequired(SessionSettings s) {
		try {
			if (s == null || !s.isSetting("SessionTimeoutRequired")) return false;
			return Boolean.parseBoolean(s.getString("SessionTimeoutRequired").trim());
		} catch (Exception e) {
			return false;
		}
	}

	/** SessionTimeoutSeconds: optional in [default]; missing or invalid = 0. */
	private static int readSessionTimeoutSeconds(SessionSettings s) {
		try {
			if (s == null || !s.isSetting("SessionTimeoutSeconds")) return 0;
			return Integer.parseInt(s.getString("SessionTimeoutSeconds").trim());
		} catch (Exception e) {
			return 0;
		}
	}

	/** isLogoutRequiredatSessionTimeout: True/False. Optional; missing = True (send Logout on timeout). */
	private static boolean readIsLogoutRequiredAtSessionTimeout(SessionSettings s) {
		try {
			if (s == null || !s.isSetting("isLogoutRequiredatSessionTimeout")) return true;
			return Boolean.parseBoolean(s.getString("isLogoutRequiredatSessionTimeout").trim());
		} catch (Exception e) {
			return true;
		}
	}

	private boolean sessionTimeoutRequiredEffective(SessionID sid) {
		try {
			if (sid != null && settings.isSetting(sid, "SessionTimeoutRequired"))
				return Boolean.parseBoolean(settings.getString(sid, "SessionTimeoutRequired").trim());
		} catch (Exception ignored) { }
		return sessionTimeoutRequiredFromConfig;
	}

	private int sessionTimeoutSecondsEffective(SessionID sid) {
		try {
			if (sid != null && settings.isSetting(sid, "SessionTimeoutSeconds"))
				return Math.max(0, Integer.parseInt(settings.getString(sid, "SessionTimeoutSeconds").trim()));
		} catch (Exception ignored) { }
		return Math.max(0, sessionTimeoutSecondsFromConfig);
	}

	private boolean isLogoutRequiredAtSessionTimeoutEffective(SessionID sid) {
		try {
			if (sid != null && settings.isSetting(sid, "isLogoutRequiredatSessionTimeout"))
				return Boolean.parseBoolean(settings.getString(sid, "isLogoutRequiredatSessionTimeout").trim());
		} catch (Exception ignored) { }
		return isLogoutRequiredAtSessionTimeoutFromConfig;
	}

	private ScheduledExecutorService getOrCreateResponseDelayScheduler() {
		if (responseDelayScheduler != null) {
			return responseDelayScheduler;
		}
		synchronized (this) {
			if (responseDelayScheduler == null) {
				responseDelayScheduler = Executors.newScheduledThreadPool(4, r -> {
					Thread t = new Thread(r, "ResponseMsgDelay-" + simulatorRoleFromConfig);
					t.setDaemon(true);
					return t;
				});
				// Periodically free zombie sessions so gateway reconnect Logon is not rejected as "already logged on".
				responseDelayScheduler.scheduleAtFixedRate(() -> {
					try {
						for (SessionID sid : new java.util.ArrayList<>(lastInboundMs.keySet())) {
							disconnectStaleSessionIfNeeded(sid, "watchdog");
						}
					} catch (Exception e) {
						log.debug("Stale-session watchdog: {}", e.getMessage());
					}
				}, 30, 30, TimeUnit.SECONDS);
			}
			return responseDelayScheduler;
		}
	}

	private ScheduledExecutorService getOrCreateSessionTimeoutScheduler() {
		if (sessionTimeoutScheduler != null) return sessionTimeoutScheduler;
		synchronized (this) {
			if (sessionTimeoutScheduler == null) {
				sessionTimeoutScheduler = Executors.newScheduledThreadPool(1, r -> {
					Thread t = new Thread(r, "SessionWallClockTimeout-" + simulatorRoleFromConfig);
					t.setDaemon(true);
					return t;
				});
			}
			return sessionTimeoutScheduler;
		}
	}

	/** After successful FIX Logon: schedule wall-clock timeout for this SessionID (ignores traffic). Logout only if isLogoutRequiredatSessionTimeout=True. */
	private void scheduleSessionWallClockTimeout(SessionID sid) {
		cancelSessionWallClockTimeout(sid);
		boolean req = sessionTimeoutRequiredEffective(sid);
		int sec = sessionTimeoutSecondsEffective(sid);
		if (!req || sec <= 0) return;
		ScheduledExecutorService sched = getOrCreateSessionTimeoutScheduler();
		final boolean sendLogoutOnTimeout = isLogoutRequiredAtSessionTimeoutEffective(sid);
		final ScheduledFuture<?>[] taskRef = new ScheduledFuture<?>[1];
		taskRef[0] = sched.schedule(() -> {
			try {
				Session s = Session.lookupSession(sid);
				if (s != null && s.isLoggedOn()) {
					if (sendLogoutOnTimeout) {
						log.info("{}: wall-clock session timeout ({}s) — sending Logout for {}", simulatorRoleFromConfig, sec, sid);
						s.logout("Session timeout (" + sec + "s wall clock)");
					} else {
						log.info("{}: wall-clock session timeout ({}s) for {} — isLogoutRequiredatSessionTimeout=False; not sending Logout",
							simulatorRoleFromConfig, sec, sid);
					}
				}
			} catch (Exception e) {
				log.warn("Session wall-clock timeout failed for {}: {}", sid, e.getMessage());
			} finally {
				sessionTimeoutTasks.remove(sid, taskRef[0]);
			}
		}, sec, TimeUnit.SECONDS);
		sessionTimeoutTasks.put(sid, taskRef[0]);
		log.info("{}: wall-clock session timeout scheduled: {}s for {} (isLogoutRequiredatSessionTimeout={})",
			simulatorRoleFromConfig, sec, sid, sendLogoutOnTimeout);
	}

	private void cancelSessionWallClockTimeout(SessionID sid) {
		ScheduledFuture<?> f = sessionTimeoutTasks.remove(sid);
		if (f != null) f.cancel(false);
	}

	/** Print whole config file to console and logs. Prefer file in current directory (same as load). */
	private void dumpConfigToConsoleAndLog(String configResourceName) {
		String header = "========== Loaded config: " + configResourceName + " ==========";
		log.info(header);
		System.out.println(header);
		InputStream in = null;
		File file = new File(configResourceName);
		if (file.isFile()) {
			try {
				in = new FileInputStream(file);
			} catch (Exception e) {
				log.warn("Could not open config file: {}", e.getMessage());
			}
		}
		if (in == null)
			in = WizFixApplication.class.getResourceAsStream(configResourceName);
		if (in == null) {
			log.warn("Config not found: {}", configResourceName);
			System.out.println("Config not found: " + configResourceName);
			return;
		}
		try (InputStream stream = in) {
			try (BufferedReader reader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))) {
				String line;
				while ((line = reader.readLine()) != null) {
					log.info("  {}", line);
					System.out.println("  " + line);
				}
			}
		} catch (Exception e) {
			log.warn("Could not dump config {}: {}", configResourceName, e.getMessage());
			System.out.println("Could not dump config: " + e.getMessage());
		}
		log.info("========== End of config: {} ==========", configResourceName);
		System.out.println("========== End of config: " + configResourceName + " ==========");
	}

	public void fromApp(Message arg0, SessionID arg1) throws FieldNotFound, IncorrectDataFormat, IncorrectTagValue, UnsupportedMessageType {
		lastInboundMs.put(arg1, System.currentTimeMillis());
		if (pendingLogonResponseSessions.contains(arg1)) {
			log.info("Ignoring app message until we send Logon back to initiator: [ {} ]", arg0.toString());
			return;
		}
		// During HeartBtDelay: queue app messages; they will be processed and reported after the delay completes.
		if (pendingHeartbeatResponseSessions.contains(arg1)) {
			heartbeatDelayAppMessageQueue.computeIfAbsent(arg1, k -> new ConcurrentLinkedQueue<>()).add(arg0.toString());
			log.info("HeartBtDelay: queued app message (will be reported after delay): [ {} ]", arg0.toString());
			return;
		}
		if (!logonRequiredEffective(arg1)) {
			log.info("Picked message from initiator: [ {} ]. Since we configured LogonRequired=N, not sending any response to initiator.", arg0.toString());
			return;
		}
		log.info("Request message received from Gateway :: [ "+ arg0.toString() +" ]");
		logIncomingMessageTags(arg0);
		if (compliancePipeline.processIncoming(arg0, arg1)) return;
		crack(arg0, arg1);
	}

	/** Process all app messages queued during HeartBtDelay; send trade responses (e.g. SPEN) to initiator after delay completed. */
	private void processQueuedAppMessagesAfterHeartbeatDelay(SessionID sessionId) {
		ConcurrentLinkedQueue<String> queue = heartbeatDelayAppMessageQueue.remove(sessionId);
		if (queue == null || queue.isEmpty()) {
			log.debug("HeartBtDelay completed: no queued app messages for session {} (queue empty or not present).", sessionId);
			return;
		}
		int count = queue.size();
		log.info("HeartBtDelay completed: processing {} queued app message(s) for session {} (sending SPEN/response after Heartbeat).", count, sessionId);
		String raw;
		int processed = 0;
		int skipped = 0;
		while ((raw = queue.poll()) != null) {
			try {
				// Parse with MessageFactory so AE becomes TradeCaptureReport; compliance and crack then build SPEN (generic Message breaks SpecValidationEngine cast and crack dispatch).
				Message msg = MessageUtils.parse(new DefaultMessageFactory(), null, raw);
				log.info("Request message (after delay) received from Gateway :: [ {} ]", raw);
				logIncomingMessageTags(msg);
				if (compliancePipeline.processIncoming(msg, sessionId)) {
					skipped++;
					log.info("HeartBtDelay: skipped queued message (compliance handled or rejected); no SPEN sent for this one.");
					continue;
				}
				crack(msg, sessionId);
				processed++;
			} catch (Exception e) {
				// Fallback: parse as generic Message so at least crack may dispatch (e.g. if MessageUtils fails).
				try {
					Message msg = new Message(raw);
					log.info("Request message (after delay) received from Gateway [fallback] :: [ {} ]", raw);
					logIncomingMessageTags(msg);
					if (compliancePipeline.processIncoming(msg, sessionId)) {
						skipped++;
						continue;
					}
					crack(msg, sessionId);
					processed++;
				} catch (Exception e2) {
					log.warn("Failed to process queued app message after HeartBtDelay: {} — raw length={} preview={}", e.getMessage(), raw != null ? raw.length() : 0, raw != null && raw.length() > 200 ? raw.substring(0, 200) + "..." : raw, e);
				}
			}
		}
		log.info("HeartBtDelay queue done for {}: processed={}, skipped={}.", sessionId, processed, skipped);
	}

	public void toApp(Message msg, SessionID arg1) throws DoNotSend {
		try {
			if (msg.getHeader().isSetField(MsgType.FIELD) && "AE".equals(msg.getHeader().getString(MsgType.FIELD))) {
				boolean possDup = msg.getHeader().isSetField(PossDupFlag.FIELD)
						&& msg.getHeader().getBoolean(PossDupFlag.FIELD);
				if (possDup) {
					log.debug("toApp: normalizing PossDup AE (43=Y) to same FINRA tag order as first send.");
				}
				prepareAeMessageForWire(msg);
			}
		} catch (FieldNotFound e) {
			log.trace("toApp AE wire prep: {}", e.getMessage());
		}
		log.info("Response message sending :: [ "+msg.toString() +" ]");
		/**TradeCaptureReport resTrdCapRpt = (TradeCaptureReport) msg;
		try {
		quickfix.fix44.TradeCaptureReport.NoSides sidesGroup = new quickfix.fix44.TradeCaptureReport.NoSides();
		
		log.info("NoSide :: ["+resTrdCapRpt.getNoSides().getValue()+"]");
		for(int grpIndex = 1; grpIndex<= resTrdCapRpt.getNoSides().getValue(); grpIndex += 1) {
			// get 'grpIndex' sidesGroup
			resTrdCapRpt.getGroup(grpIndex, sidesGroup);
			
			log.info("Side Value ["+sidesGroup.getSide().getValue()+"]");
			
			// NoPartyIds subgroup
			quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs partyIdsGroup = new quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs();
			
			log.info("NoPartyIDs :: ["+sidesGroup.getParties().getNoPartyIDs().getValue()+"]");
			for(int partyIndex =1;  partyIndex <= sidesGroup.getParties().getNoPartyIDs().getValue(); partyIndex +=1 ) {
				
				// get 'partyIndex' partyIdsGroup from sidesGroup
				sidesGroup.getGroup(partyIndex, partyIdsGroup);					
				log.info("Before :: PartyID ["+partyIdsGroup.getPartyID().getValue()+"]   PartyRole ["+partyIdsGroup.getPartyRole().getValue()+"]");
				
				if(17 == partyIdsGroup.getPartyRole().getValue()) {
				//	sidesGroup.removeGroup(partyIdsGroup);						
				//	partyIdsGroup.set(new PartyID("JPMS"));						
					log.info("After :: PartyID ["+partyIdsGroup.getPartyID().getValue()+"]   PartyRole ["+partyIdsGroup.getPartyRole().getValue()+"]");
					//sidesGroup.addGroup(partyIdsGroup);	
					break;
				}					
			}
		}
		}
		catch(Exception e) {
			
		}
		**/
	}
			
	// TradeReportTransType : 0=new, 1=cancel, 2=Replace, ----------IN
	public void onMessage(TradeCaptureReport msg, SessionID sessionID) throws FieldNotFound, SessionNotFound, ConfigError, FieldConvertError, InterruptedException {

		int delaySecs = responseMsgDelayTimeEffective(sessionID);
		if (responseMsgDelayEffective(sessionID) && delaySecs > 0) {
			// IMPORTANT: do NOT Thread.sleep on the QF/J session dispatcher. Sleeping here blocks heartbeats
			// for HeartBtInt*~2 (~60s with HB=30) and the gateway disconnects before ResponseMsgDelayTime
			// (120–150s) finishes — so no AE is ever sent. Schedule the response on a side thread instead.
			log.info("ResponseMsgDelay=Y: AE response for {} scheduled in {}s (session dispatcher free for heartbeats)",
					sessionID, delaySecs);
			int timeoutSecs = sessionTimeoutSecondsEffective(sessionID);
			if (sessionTimeoutRequiredEffective(sessionID) && timeoutSecs > 0 && timeoutSecs < delaySecs
					&& isLogoutRequiredAtSessionTimeoutEffective(sessionID)) {
				log.warn("ResponseMsgDelayTime={}s > SessionTimeoutSeconds={}s with Logout on timeout — session may Logout before delayed AE is sent. Raise SessionTimeoutSeconds or set isLogoutRequiredatSessionTimeout=False.",
						delaySecs, timeoutSecs);
			}
			final TradeCaptureReport delayedMsg = msg;
			final SessionID delayedSid = sessionID;
			final long epochAtSchedule = currentSessionEpoch(sessionID);
			ScheduledFuture<?> future = getOrCreateResponseDelayScheduler().schedule(() -> {
				try {
					if (currentSessionEpoch(delayedSid) != epochAtSchedule) {
						log.info("ResponseMsgDelay: session {} epoch changed (logout/reconnect) — dropping delayed AE", delayedSid);
						return;
					}
					disconnectStaleSessionIfNeeded(delayedSid, "before delayed AE send");
					Session s = Session.lookupSession(delayedSid);
					if (s == null || !s.isLoggedOn()) {
						log.warn("ResponseMsgDelay: session {} not logged on after {}s — dropping delayed AE response",
								delayedSid, delaySecs);
						return;
					}
					log.info("ResponseMsgDelay: {}s elapsed — sending AE response for {}", delaySecs, delayedSid);
					onMessageHold(delayedMsg, delayedSid);
				} catch (Exception e) {
					log.error("ResponseMsgDelay: failed delayed AE for {}: {}", delayedSid, e.getMessage(), e);
				}
			}, delaySecs, TimeUnit.SECONDS);
			pendingDelayedResponses.computeIfAbsent(sessionID, k -> new ConcurrentLinkedQueue<>()).add(future);
			return;
		}
		onMessageHold(msg, sessionID);
	}
	
	public synchronized void onMessageHold(TradeCaptureReport msg, SessionID sessionID) throws FieldNotFound, SessionNotFound, ConfigError, FieldConvertError {
		
		//log.info("message rescieved :: "+msg);	
		//REJECT processing ... send trade with price = 555 .. will send reject for that trades
		if(traceNotAvailable) {
			processingREJ(msg, sessionID, msg.getHeader().getField(new TargetSubID()).getValue());
		}else if(555 == msg.getLastPx().getValue()) {
			processingREJ(msg, sessionID, msg.getHeader().getField(new TargetSubID()).getValue());			
		}else if(666 == msg.getLastPx().getValue()) {
			processingREJ(msg, sessionID, msg.getHeader().getField(new TargetSubID()).getValue());			
		}else {
			//NEW
			if (0 == msg.getTradeReportTransType().getValue()) {
				processingTradeEntry(msg, sessionID, msg.getHeader().getField(new TargetSubID()).getValue());
				
				/*	if("SP".equalsIgnoreCase( msg.getHeader().getField(new TargetSubID()).getValue())) {
					processingTradeEntry(msg, sessionID, "SPEN");
				}else if("CA".equalsIgnoreCase( msg.getHeader().getField(new TargetSubID()).getValue())) {
					processingTradeEntry(msg, sessionID, "CAEN");
				}else if("TS".equalsIgnoreCase( msg.getHeader().getField(new TargetSubID()).getValue())) {
					processingTradeEntry(msg, sessionID, "TSEN");
				}	*/				
				
			}//CANCEL 
			else if (1 == msg.getTradeReportTransType().getValue()) {
				
				if(!msg.isSetField(22009)) {
					processingTradeCancel(msg, sessionID, msg.getHeader().getField(new TargetSubID()).getValue());
				}else {
					processingTradeReversal(msg, sessionID, msg.getHeader().getField(new TargetSubID()).getValue());
				}
				
				/*if("SP".equalsIgnoreCase( msg.getHeader().getField(new TargetSubID()).getValue())) {
					if(!msg.isSetField(22009)) {
						processingTradeCancel(msg, sessionID, "SPCX");
					}else {
						processingTradeReversal(msg, sessionID, "SPHX");
					}
				}else if("CA".equalsIgnoreCase( msg.getHeader().getField(new TargetSubID()).getValue())) {
					if(!msg.isSetField(22009)) {
						processingTradeCancel(msg, sessionID, "CACX");
					}else {
						processingTradeReversal(msg, sessionID, "CAHX");
					}
				}else if("TS".equalsIgnoreCase( msg.getHeader().getField(new TargetSubID()).getValue())) {
					processingTradeCancel(msg, sessionID, "TSCX");
				}
				*/
			}//MODIFY
			else if (2 == msg.getTradeReportTransType().getValue()) {
				processingTradeCorrection(msg, sessionID, msg.getHeader().getField(new TargetSubID()).getValue()); 
				/*
				 * if("SP".equalsIgnoreCase( msg.getHeader().getField(new TargetSubID()).getValue())) { processingTradeCorrection(msg, sessionID, "SPCR"); }else if("CA".equalsIgnoreCase( msg.getHeader().getField(new
				 * TargetSubID()).getValue())) { processingTradeCorrection(msg, sessionID, "CACR"); }else if("TS".equalsIgnoreCase( msg.getHeader().getField(new TargetSubID()).getValue())) {
				 * processingTradeCorrection(msg, sessionID, "TSCR"); }
				 */
				
			} else if (4 == msg.getTradeReportTransType().getValue()) {
				processingTradeReversal(msg, sessionID, "TS");
			}
		}
	}
	
	// REJECT
	private void processingREJ(TradeCaptureReport reqTrdCapRpt, SessionID sessionID, String securityType) throws FieldNotFound, SessionNotFound {
		
		TradeCaptureReportAck resTrdCapRpt = new TradeCaptureReportAck();
		
		if("TS".equalsIgnoreCase(securityType)) {
			resTrdCapRpt.setField(new TradeReportID(getTrdRptID()));
			resTrdCapRpt.setField(new TradeReportRefID(reqTrdCapRpt.getTradeReportID().getValue()));				
		}else {
			resTrdCapRpt.setField(new TradeReportID(reqTrdCapRpt.getTradeReportID().getValue()));
			//resTrdCapRpt.setField(new TradeReportID(getTrdRptID()));
			//resTrdCapRpt.setField(new TradeReportRefID(reqTrdCapRpt.getTradeReportID().getValue()));			
		}		
		
		//resTrdCapRpt.setField(new TradeReportTransType(TradeReportTransType.NEW));
		resTrdCapRpt.setField(new TradeReportTransType(reqTrdCapRpt.getTradeReportTransType().getValue()));
		
		//resTrdCapRpt.setField(new TradeReportType(TradeReportType.SUBMIT));
		resTrdCapRpt.setField(new TradeReportType(reqTrdCapRpt.getTradeReportType().getValue()));
		
		resTrdCapRpt.setField(new ExecType(ExecType.REJECTED));
		resTrdCapRpt.setField(new TradeRptStatus(TradeRptStatus.REJECTED));
		
		/*
		 * Instrument instrument = new Instrument(); instrument.set(new
		 * SecurityID(reqTrdCapRpt.getSecurityID().getValue())); instrument.set(new
		 * SecurityIDSource(reqTrdCapRpt.getSecurityIDSource().getValue()));
		 * resTrdCapRpt.set(instrument);
		 */
		resTrdCapRpt.set(reqTrdCapRpt.getInstrument());

		//572 -> 571
		// 571 
		//resTrdCapRpt.setField(new TradeReportRejectReason(TradeReportRejectReason.INVALID_PARTY_ONFORMATION));
		
		if(traceNotAvailable) {
			resTrdCapRpt.setField(new TradeReportRejectReason(4069));
			resTrdCapRpt.setField(new Text("!REJ - TRACE TEMPORARILY NOT AVAILABLE"));			
			log.info("TraceNotAvailable ... REJ processed...");
		}else {
			resTrdCapRpt.setField(new TradeReportRejectReason(4005));
			resTrdCapRpt.setField(new Text("!REJ - INVALID PRICE"));				
		}

		resTrdCapRpt.reverseRoute(reqTrdCapRpt.getHeader());
		
		resTrdCapRpt.getHeader().setField(new MsgType("AR"));

		GatewayAllocQtyEcho.copyTag80IfPresent(reqTrdCapRpt, resTrdCapRpt);
		Session.sendToTarget(resTrdCapRpt, sessionID);
	}
	
	/**
	 * Before {@code stripNoSidesTagsFromRoot} on resend (43=Y): stored AE may have 552=N but side tags only on the root.
	 * Stripping without rebuilding leaves NumInGroup mismatch (JPMS 373=16). Rebuild NoSides from 1011 when needed.
	 */
	private void repairOutboundAeNoSidesForWire(TradeCaptureReport msg) {
		int declared;
		try {
			declared = msg.getNoSides().getValue();
		} catch (FieldNotFound e) {
			return;
		}
		if (declared < 1) {
			return;
		}
		int populated = FinraAeBodyReorderUtil.countPopulatedNoSides(msg);
		if (populated >= declared) {
			return;
		}
		log.info("AE wire repair: NoSides declared={} populated={} (resend or legacy store) — rebuilding side groups.", declared, populated);

		if (populated == 0 && FinraAeBodyReorderUtil.hasRootSideTags(msg)) {
			try {
				TradeCaptureReport.NoSides g = buildSidesGroupFromRootFlatTags(msg);
				if (g != null) {
					FinraAeBodyReorderUtil.clearNoSides(msg);
					msg.addGroup(g);
					populated = 1;
				}
			} catch (Exception e) {
				log.trace("relocate flat root side tags: {}", e.getMessage());
			}
		}

		populated = FinraAeBodyReorderUtil.countPopulatedNoSides(msg);
		if (populated >= declared) {
			return;
		}

		String eventSource = null;
		try {
			eventSource = msg.getField(new StringField(1011)).getValue();
		} catch (Exception ignored) {
		}
		if (eventSource != null && eventSource.length() >= 2) {
			String suffix = eventSource.substring(eventSource.length() - 2);
			if ("EN".equals(suffix) || "CR".equals(suffix)) {
				ensureENHasTwoSidesWithStructure(msg, msg);
				return;
			}
			if ("HX".equals(suffix)) {
				ensureHXHasTwoSidesWithStructure(msg);
				return;
			}
			if ("CX".equals(suffix)) {
				ensureCXHasOneSideWithStructure(msg);
				return;
			}
		}
		ensureResponseHasSides(msg);
	}

	/**
	 * Single outbound AE wire pipeline: repair NoSides → FINRA reorder → strip illegal root tags → sync 552.
	 * Used on first send ({@code applyAePricingEchoAndFinraCaenOrder}) and every {@code toApp} (including 43=Y resend).
	 * Match Status (SPMA/CAMA/TSMA) uses a separate path so existing EN/CR/CX/HX ack behavior is unchanged.
	 */
	private void prepareOutboundAeForWire(TradeCaptureReport msg) {
		if (isMatchStatusMessage(msg)) {
			prepareMatchStatusOutboundAeForWire(msg);
			return;
		}
		repairOutboundAeNoSidesForWire(msg);
		FinraAeBodyReorderUtil.reorderOutboundAeBody(msg);
		FinraAeBodyReorderUtil.stripNoSidesTagsFromRoot(msg);
		int declared = 0;
		try {
			declared = msg.getNoSides().getValue();
		} catch (FieldNotFound ignored) {
		}
		if (declared > 0 && FinraAeBodyReorderUtil.countPopulatedNoSides(msg) < declared) {
			repairOutboundAeNoSidesForWire(msg);
			FinraAeBodyReorderUtil.reorderOutboundAeBody(msg);
			FinraAeBodyReorderUtil.stripNoSidesTagsFromRoot(msg);
		}
		FinraAeBodyReorderUtil.syncNoSidesCountToPopulatedGroups(msg);
	}

	private boolean isMatchStatusMessage(TradeCaptureReport msg) {
		try {
			if (msg.isSetField(1011)) {
				String ev = msg.getField(new StringField(1011)).getValue();
				return ev != null && ev.endsWith("MA");
			}
		} catch (FieldNotFound ignored) {
		}
		return false;
	}

	/** Wire prep for SPMA/CAMA/TSMA only — does not alter EN/CR/CX/HX ack pipeline. */
	private void prepareMatchStatusOutboundAeForWire(TradeCaptureReport msg) {
		repairMatchStatusNoSidesForWire(msg);
		FinraAeBodyReorderUtil.reorderOutboundAeBody(msg);
		FinraAeBodyReorderUtil.stripNoSidesTagsFromRoot(msg);
		enforceMaNoSidesCountIfNeeded(msg);
		FinraAeBodyReorderUtil.finalizeMaNoSidesCount(msg);
		FinraAeBodyReorderUtil.stripNoSidesTagsFromRoot(msg);
		try {
			msg.setField(new NoSides(2));
		} catch (Exception e) {
			log.trace("MA final NoSides(2): {}", e.getMessage());
		}
	}

	private void repairMatchStatusNoSidesForWire(TradeCaptureReport msg) {
		int populated = FinraAeBodyReorderUtil.countPopulatedNoSides(msg);
		if (populated == 2) {
			return;
		}
		log.info("MA wire repair: NoSides populated={} — rebuilding two sides.", populated);
		ensureMAHasTwoSidesWithStructure(msg, msg);
	}

	/** CAMA/SPMA/TSMA require exactly two NoSides groups (552=2). */
	private void enforceMaNoSidesCountIfNeeded(TradeCaptureReport msg) {
		try {
			String ev = msg.getField(new StringField(1011)).getValue();
			if (ev == null || !ev.endsWith("MA")) {
				return;
			}
			int populated = FinraAeBodyReorderUtil.countPopulatedNoSides(msg);
			if (populated != 2) {
				log.info("MA wire fix: NoSides populated={} — rebuilding two sides.", populated);
				ensureMAHasTwoSidesWithStructure(msg, msg);
			}
			msg.setField(new NoSides(2));
		} catch (Exception e) {
			log.trace("enforceMaNoSidesCountIfNeeded: {}", e.getMessage());
		}
	}

	/**
	 * Prepare AE on the message QuickFIX will send. PossDup (43=Y) uses the same pipeline as first send.
	 * Non-{@link TradeCaptureReport} instances are round-tripped through a TCR so group repair/reorder applies.
	 */
	private void prepareAeMessageForWire(Message msg) {
		if (msg instanceof TradeCaptureReport) {
			prepareOutboundAeForWire((TradeCaptureReport) msg);
			return;
		}
		try {
			String raw = msg.toString();
			TradeCaptureReport tcr = new TradeCaptureReport();
			tcr.fromString(raw, null, false);
			prepareOutboundAeForWire(tcr);
			msg.fromString(tcr.toString(), null, false);
		} catch (Exception e) {
			log.trace("prepareAeMessageForWire round-trip: {} — strip root only", e.getMessage());
			FinraAeBodyReorderUtil.stripNoSidesTagsFromRoot(msg);
		}
	}

	/** One NoSides from flat root 54/37/447/448/452/453 (legacy stored resend layout). */
	private TradeCaptureReport.NoSides buildSidesGroupFromRootFlatTags(TradeCaptureReport msg) {
		try {
			char sideVal = '1';
			if (msg.isSetField(54)) {
				StringField sf = new StringField(54);
				msg.getField(sf);
				String v = sf.getValue();
				if (v != null && !v.isEmpty()) {
					sideVal = v.charAt(0);
				}
			}
			String partyId = "SIM";
			int partyRole = 1;
			if (msg.isSetField(448)) {
				partyId = msg.getString(448);
			}
			if (msg.isSetField(452)) {
				partyRole = msg.getInt(452);
			}
			return buildSidesGroup(sideVal, partyId, partyRole);
		} catch (Exception e) {
			log.trace("buildSidesGroupFromRootFlatTags: {}", e.getMessage());
			return null;
		}
	}

	/** On outgoing AE to initiator: remove from message BODY only tags that must not appear at body level.
	 * 37, 54, 44, 447, 448, 452, 453, 58, 523, 528, 802, 803 only valid inside NoSides groups; initiator rejects them at body (e.g. "Tag not defined, field=58"). */
	private void removeOrderIDFromTradeCaptureReport(TradeCaptureReport msg) {
		FinraAeBodyReorderUtil.stripNoSidesTagsFromRoot(msg);
		// Remove 44 from each NoSides group (447 stays in NoPartyIDs — we set it in buildSidesGroup)
		try {
			int n = msg.getNoSides().getValue();
			for (int i = 1; i <= n; i++) {
				quickfix.fix44.TradeCaptureReport.NoSides grp = new quickfix.fix44.TradeCaptureReport.NoSides();
				msg.getGroup(i, grp);
				try {
					if (grp.isSetField(44)) {
						grp.removeField(44);
						msg.replaceGroup(i, grp);
					}
				} catch (Exception e) { log.trace("Remove 44 from group {}: {}", i, e.getMessage()); }
			}
		} catch (Exception e) { log.trace("NoSides iteration: {}", e.getMessage()); }
	}

	// NEW
	private void processingTradeEntry(TradeCaptureReport reqTrdCapRpt, SessionID sessionID, String securityType) {
		TradeCaptureReport inboundSnapshot = snapshotInboundForMatch(reqTrdCapRpt);

		TradeCaptureReport resTrdCapRpt = new TradeCaptureReport();

		try {
			resTrdCapRpt = reqTrdCapRpt;
			
			if(999 == reqTrdCapRpt.getLastPx().getValue()) {
				log.info("*****    752 tag is not building ....");
				//resTrdCapRpt.setField(new TradeReportRefID()); // TradeReportRefID
			}else {
				resTrdCapRpt.setField(new TradeReportRefID(reqTrdCapRpt.getTradeReportID().getValue())); // TradeReportRefID
			}
			
			resTrdCapRpt.setField(new MessageEventSource(securityType+"EN")); // MessageEventSource
			resTrdCapRpt.setField(new TradeReportID(getTrdRptID())); // TradeReportID
			resTrdCapRpt.setField(new StringField(22011, getControlDate()));// ControlDate
			resTrdCapRpt.setField(new TradeID(getFinraControlNo(securityType)));// TradeID

			Instrument instrument = new Instrument();
			resTrdCapRpt.get(instrument);

			instrument.set(new NoSecurityAltID(1)); 
			TradeCaptureReport.NoSecurityAltID altIDGrp = new TradeCaptureReport.NoSecurityAltID();
			altIDGrp.set(new SecurityAltIDSource(FinraSecurityIDSource.SYMBOL));
			altIDGrp.set(new SecurityAltID("Need2Generate"));
			instrument.addGroup(altIDGrp);
			resTrdCapRpt.set(instrument);

			resTrdCapRpt.setField(new TradeModifier3(TradeModifier3.T));// TradeModifier3
			
		//	resTrdCapRpt.setField(new CopyMsgIndicator(false));
			
			resTrdCapRpt.reverseRoute(reqTrdCapRpt.getHeader());
			// Outgoing AE pipeline: body cleanup (37,54 only in groups), sides with 54/37, required FIX tags
			removeOrderIDFromTradeCaptureReport(resTrdCapRpt);
			ensureResponseHasSides(resTrdCapRpt);
			ensureMandatoryFieldsForAE(resTrdCapRpt);
			ensureExpectedFieldsForInitiator(resTrdCapRpt);
			ensureDefaultsForENResponse(resTrdCapRpt);    // fill blank/null body fields with FIX defaults for EN
			ensureENHasTwoSidesWithStructure(resTrdCapRpt, reqTrdCapRpt); // CAEN/SPEN/TSEN: 552=2; AllocQty in NoAllocs per FIX 4.4
			removeTagsNotExpectedForEN(resTrdCapRpt);   // strip 939, 22002 so format matches valid initiator sample
			applyAePricingEchoAndFinraCaenOrder(reqTrdCapRpt, resTrdCapRpt);
			Session.sendToTarget(resTrdCapRpt, sessionID);
			compliancePipeline.getLifecycleEngine().markAccepted(resTrdCapRpt.getTradeReportID().getValue(), sessionID);
			String productEn = normalizeProductPrefix(securityType);
			matchStatusContextStore.recordFromAck(reqTrdCapRpt, resTrdCapRpt, productEn);
			maybeSendMatchStatusAck(reqTrdCapRpt, sessionID, productEn, resTrdCapRpt, MatchStatusEvent.MATCHED, inboundSnapshot);

			if(777 == reqTrdCapRpt.getLastPx().getValue()) {
				log.info("*****    Processing NEW ALLEGE request....");				
				processingAllege(resTrdCapRpt, sessionID, securityType, "SPAL");				
			}
		} catch (SessionNotFound sessionNotFound) {
			sessionNotFound.printStackTrace();
		} catch (FieldNotFound ex) {
			log.error("Error ::",ex);
			java.util.logging.Logger.getLogger(WizFixApplication.class.getName()).log(Level.SEVERE, null, ex);
		}
	}
		
	// MODIFICATION
	private void processingTradeCorrection(TradeCaptureReport reqTrdCapRpt, SessionID sessionID, String securityType) {
		TradeCaptureReport inboundSnapshot = snapshotInboundForMatch(reqTrdCapRpt);
		TradeCaptureReport resTrdCapRpt = new TradeCaptureReport();

		try {
			resTrdCapRpt = reqTrdCapRpt;
			
			String originalCtrlDate = reqTrdCapRpt.getField(new StringField(22011)).getValue();			
			resTrdCapRpt.setField(new StringField(22012, originalCtrlDate));// originalCtrlDate
			
			String originalTradeID = reqTrdCapRpt.getField(new StringField(1003)).getValue();
			resTrdCapRpt.setField(new StringField(1126, originalTradeID));// originalTradeID
			
			//resTrdCapRpt.setField(new TradeReportRefID(reqTrdCapRpt.getTradeReportID().getValue())); // TradeReportRefID
			if(999 == reqTrdCapRpt.getLastPx().getValue()) {
				log.info("*****    752 tag is not building ....");
				//resTrdCapRpt.setField(new TradeReportRefID()); // TradeReportRefID
			}else {
				resTrdCapRpt.setField(new TradeReportRefID(reqTrdCapRpt.getTradeReportID().getValue())); // TradeReportRefID
			}

			resTrdCapRpt.setField(new MessageEventSource(securityType+"CR")); // MessageEventSource
			resTrdCapRpt.setField(new TradeReportID(getTrdRptID())); // TradeReportID
			resTrdCapRpt.setField(new StringField(22011, getControlDate()));// ControlDate
			resTrdCapRpt.setField(new TradeID(getFinraControlNo(securityType)));// TradeID			
			
			Instrument instrument = new Instrument();
			resTrdCapRpt.get(instrument);

			instrument.set(new NoSecurityAltID(1)); //
			TradeCaptureReport.NoSecurityAltID altIDGrp = new TradeCaptureReport.NoSecurityAltID();
			altIDGrp.set(new SecurityAltIDSource(FinraSecurityIDSource.SYMBOL));
			altIDGrp.set(new SecurityAltID("Need2Generate"));
			instrument.addGroup(altIDGrp);
			resTrdCapRpt.set(instrument);

			resTrdCapRpt.setField(new TradeModifier3(TradeModifier3.T));// TradeModifier3

			resTrdCapRpt.reverseRoute(reqTrdCapRpt.getHeader());
			removeOrderIDFromTradeCaptureReport(resTrdCapRpt);
			ensureResponseHasSides(resTrdCapRpt);
			ensureMandatoryFieldsForAE(resTrdCapRpt);
			ensureExpectedFieldsForInitiator(resTrdCapRpt);
			ensureDefaultsForENResponse(resTrdCapRpt);    // fill blank/null body fields with FIX defaults for CR
			ensureENHasTwoSidesWithStructure(resTrdCapRpt, reqTrdCapRpt); // CACR/SPCR/TSCR: 552=2
			removeTagsNotExpectedForEN(resTrdCapRpt);     // strip 939, 22002 for CR
			applyAePricingEchoAndFinraCaenOrder(reqTrdCapRpt, resTrdCapRpt);
			Session.sendToTarget(resTrdCapRpt, sessionID);
			sendContraConfirmationCopy(resTrdCapRpt, inboundSnapshot);
			String productCr = normalizeProductPrefix(securityType);
			matchStatusContextStore.recordFromAck(reqTrdCapRpt, resTrdCapRpt, productCr);
			maybeSendMatchStatusAck(reqTrdCapRpt, sessionID, productCr, resTrdCapRpt, MatchStatusEvent.MATCHED, inboundSnapshot);
			
			if(777 == reqTrdCapRpt.getLastPx().getValue()) {
				log.info("Processing ALLEGE for Trade Correction....");
				processingAllege(resTrdCapRpt, sessionID, securityType, securityType+"CR");				
			}
			
		} catch (SessionNotFound sessionNotFound) {
			sessionNotFound.printStackTrace();
		} catch (FieldNotFound ex) {
			log.error("Error ::",ex);
			java.util.logging.Logger.getLogger(WizFixApplication.class.getName()).log(Level.SEVERE, null, ex);
		}
	}

	// CANCEL
	private void processingTradeCancel(TradeCaptureReport reqTrdCapRpt, SessionID sessionID, String securityType)
			throws FieldNotFound, SessionNotFound {
		TradeCaptureReport inboundSnapshot = snapshotInboundForMatch(reqTrdCapRpt);
		TradeCaptureReport resTrdCapRpt = new TradeCaptureReport();

		try {
			resTrdCapRpt = reqTrdCapRpt;
			
			//resTrdCapRpt.setField(new TradeReportRefID(reqTrdCapRpt.getTradeReportID().getValue())); // TradeReportRefID
			if(999 == reqTrdCapRpt.getLastPx().getValue()) {
				log.info("*****    752 tag is not building ....");
				//resTrdCapRpt.setField(new TradeReportRefID()); // TradeReportRefID
			}else {
				resTrdCapRpt.setField(new TradeReportRefID(reqTrdCapRpt.getTradeReportID().getValue())); // TradeReportRefID
			}

			resTrdCapRpt.setField(new MessageEventSource(securityType+"CX")); // MessageEventSource
			resTrdCapRpt.setField(new TradeReportID(getTrdRptID())); // TradeReportID
			resTrdCapRpt.setField(new StringField(22011, getControlDate()));//ControlDate
			// resTrdCapRpt.setField(new TradeID(getFinraControlNo()));//TradeID

			// resTrdCapRpt.setField(new TradeReportTransType(TradeReportTransType.CANCEL));
			// need to set how
			// resTrdCapRpt.setField(new PreviouslyReported(false));

			/**
			 * Instrument instrument = new Instrument(); resTrdCapRpt.get(instrument);
			 * instrument.set(new NoSecurityAltID(1)); TradeCaptureReport.NoSecurityAltID
			 * altIDGrp = new TradeCaptureReport.NoSecurityAltID(); altIDGrp.set(new
			 * SecurityAltIDSource(FinraSecurityIDSource.SYMBOL)); altIDGrp.set(new
			 * SecurityAltID("Need2Generate")); instrument.addGroup(altIDGrp);
			 * resTrdCapRpt.set(instrument);
			 **/

			resTrdCapRpt.setField(new TradeModifier3(TradeModifier3.T));//TradeModifier3

			resTrdCapRpt.reverseRoute(reqTrdCapRpt.getHeader());
			removeOrderIDFromTradeCaptureReport(resTrdCapRpt);
			ensureResponseHasSides(resTrdCapRpt);
			ensureMandatoryFieldsForAE(resTrdCapRpt);
			ensureExpectedFieldsForInitiator(resTrdCapRpt);
			// Initiator expected list for CACX/SPCX/TSCX: no 64, 454, 455, 456, 939, 22002, 9854, 22004, 22005, 22006, 22009, 22013, 22016, 22036
			for (int tag : new int[] { 64, 454, 455, 456, 939, 22002, 9854, 22004, 22005, 22006, 22009, 22013, 22016, 22036 }) {
				try { resTrdCapRpt.removeField(tag); } catch (Exception ignored) { }
			}
			ensureCXHasOneSideWithStructure(resTrdCapRpt); // 552=1, one side: 54=2, 37=NONE, 453=1, 448=JPMS, 447=C, 452=1
			GatewayAllocQtyEcho.copyInboundPricingToReportingSide(reqTrdCapRpt, resTrdCapRpt);
			GatewayAllocQtyEcho.stripRootLevelPricingTags(resTrdCapRpt);
			reorderAckBodyAfterStrip(resTrdCapRpt);
			Session.sendToTarget(resTrdCapRpt, sessionID);
			sendContraConfirmationCopy(resTrdCapRpt, inboundSnapshot);
			String productCx = normalizeProductPrefix(securityType);
			matchStatusContextStore.recordFromAck(reqTrdCapRpt, resTrdCapRpt, productCx);
			maybeSendMatchStatusAck(reqTrdCapRpt, sessionID, productCx, resTrdCapRpt, MatchStatusEvent.UNMATCHED, inboundSnapshot);
						
		} catch (SessionNotFound sessionNotFound) {
			sessionNotFound.printStackTrace();
		} catch (FieldNotFound ex) {
			log.error("Error ::",ex);
			java.util.logging.Logger.getLogger(WizFixApplication.class.getName()).log(Level.SEVERE, null, ex);
		}
	}

	//Historic
	private void processingTradeReversal(TradeCaptureReport reqTrdCapRpt, SessionID sessionID, String securityType) {
		TradeCaptureReport inboundSnapshot = snapshotInboundForMatch(reqTrdCapRpt);
		TradeCaptureReport resTrdCapRpt = new TradeCaptureReport();

		try {
			resTrdCapRpt = reqTrdCapRpt;
			resTrdCapRpt.setField(new TradeReportRefID(reqTrdCapRpt.getTradeReportID().getValue())); // TradeReportRefID

			resTrdCapRpt.setField(new MessageEventSource(securityType+"HX")); // MessageEventSource
			resTrdCapRpt.setField(new TradeReportID(getTrdRptID())); // TradeReportID
			resTrdCapRpt.setField(new StringField(22011, getControlDate()));//ControlDate
			resTrdCapRpt.setField(new TradeID(getFinraControlNo(securityType)));//TradeID

			// resTrdCapRpt.setField(new TradeReportTransType(TradeReportTransType.CANCEL));
			// need to set how
			// resTrdCapRpt.setField(new PreviouslyReported(false));

			Instrument instrument = new Instrument(); 
			reqTrdCapRpt.get(instrument);
			
			instrument.set(new NoSecurityAltID(1));
			
			TradeCaptureReport.NoSecurityAltID altIDGrp = new TradeCaptureReport.NoSecurityAltID(); 
			altIDGrp.set(new SecurityAltIDSource(FinraSecurityIDSource.SYMBOL)); 
			altIDGrp.set(new SecurityAltID("Need2Generate")); 
			instrument.addGroup(altIDGrp);
			
			resTrdCapRpt.set(instrument);
			 
			
			/*
			 * StringField tradeID = new StringField(1003); resTrdCapRpt.setField(new
			 * StringField(1126, reqTrdCapRpt.getField(tradeID).getValue()));// Orginal
			 */			
			resTrdCapRpt.setField(new TradeModifier3(TradeModifier3.T));//TradeModifier3

			resTrdCapRpt.reverseRoute(reqTrdCapRpt.getHeader());
			removeOrderIDFromTradeCaptureReport(resTrdCapRpt);
			ensureResponseHasSides(resTrdCapRpt);
			ensureMandatoryFieldsForAE(resTrdCapRpt);
			ensureExpectedFieldsForInitiator(resTrdCapRpt);
			ensureDefaultsForHXResponse(resTrdCapRpt);     // fill blank/null body fields with FIX defaults for HX
			removeTagsNotExpectedForHX(resTrdCapRpt);       // CAHX/SPHX/TSHX: no 939, 22002, 22036
			ensureHXHasTwoSidesWithStructure(resTrdCapRpt); // 552=2, first side 453=2 TEST/JPMB, 528/58; second side C/17
			GatewayAllocQtyEcho.copyInboundPricingToReportingSide(reqTrdCapRpt, resTrdCapRpt);
			GatewayAllocQtyEcho.stripRootLevelPricingTags(resTrdCapRpt);
			reorderAckBodyAfterStrip(resTrdCapRpt);
			Session.sendToTarget(resTrdCapRpt, sessionID);
			String productHx = normalizeProductPrefix(securityType);
			matchStatusContextStore.recordFromAck(reqTrdCapRpt, resTrdCapRpt, productHx);
			maybeSendMatchStatusAck(reqTrdCapRpt, sessionID, productHx, resTrdCapRpt, MatchStatusEvent.UNMATCHED, inboundSnapshot);
		} catch (SessionNotFound sessionNotFound) {
			sessionNotFound.printStackTrace();
			log.error("Error ::",sessionNotFound);
		} catch (FieldNotFound ex) {
			log.error("Error ::",ex);
			java.util.logging.Logger.getLogger(WizFixApplication.class.getName()).log(Level.SEVERE, null, ex);
		}
	}

	private enum MatchStatusEvent {
		MATCHED, UNMATCHED
	}

	private String normalizeProductPrefix(String securityType) {
		if (securityType == null || securityType.isEmpty()) {
			return "CA";
		}
		String s = securityType.trim().toUpperCase();
		if (s.startsWith("SP")) {
			return "SP";
		}
		if (s.startsWith("TS")) {
			return "TS";
		}
		if (s.startsWith("CA")) {
			return "CA";
		}
		return s.length() >= 2 ? s.substring(0, 2) : s;
	}

	private boolean twoPartyMatchEnabled() {
		return simulatorRoleFromConfig != null && "Secondary".equalsIgnoreCase(simulatorRoleFromConfig);
	}

	/** Clone before the ack path rewrites NoSides. Null on primary, where one-gateway match is unchanged. */
	private TradeCaptureReport snapshotInboundForMatch(TradeCaptureReport req) {
		if (!twoPartyMatchEnabled() || req == null) {
			return null;
		}
		try {
			return (TradeCaptureReport) req.clone();
		} catch (Exception e) {
			log.warn("Two-party match: inbound snapshot failed: {}", e.getMessage());
			return null;
		}
	}

	private void maybeSendMatchStatusAck(TradeCaptureReport req, SessionID sessionID, String productPrefix,
			TradeCaptureReport ackMsg, MatchStatusEvent event, TradeCaptureReport inboundSnapshot) {
		try {
			if (twoPartyMatchEnabled()) {
				handleTwoPartyMatch(inboundSnapshot != null ? inboundSnapshot : req, sessionID, productPrefix, ackMsg, event);
				return;
			}
			if (!sendMatchStatusAckEffective(sessionID)) {
				return;
			}
			if (!DealerTradeMatchEligibility.isEligibleForMatchStatus(req)) {
				return;
			}
			MatchStatusContextStore.MatchStatusContext ctx = matchStatusContextStore.resolve(req, ackMsg, productPrefix);
			if (ctx == null) {
				log.warn("Match Status skipped: no context for inbound trade.");
				return;
			}
			if (event == MatchStatusEvent.UNMATCHED && !ctx.matched) {
				log.debug("Match Status skipped: cancel/reversal on trade that was never matched.");
				return;
			}
			int delay = matchStatusAckDelaySecsEffective(sessionID);
			if (delay > 0) {
				Thread.sleep(delay * 1000L);
			}
			processingTradeMatchStatus(req, sessionID, ctx, event == MatchStatusEvent.UNMATCHED);
		} catch (InterruptedException e) {
			Thread.currentThread().interrupt();
		} catch (Exception e) {
			log.warn("maybeSendMatchStatusAck: {}", e.getMessage(), e);
		}
	}

	/**
	 * Secondary only. A dealer entry stays open until opposite-side quantity is available
	 * (JPMS contra JPMB, or JPMB contra JPMS). Supports exact 1:1 plus residual One-to-Many /
	 * Many-to-One. Match Status (SPMA/CAMA/TSMA) is sent to JPMS only for now.
	 */
	private void handleTwoPartyMatch(TradeCaptureReport inbound, SessionID sessionID, String productPrefix,
			TradeCaptureReport ackMsg, MatchStatusEvent event) throws InterruptedException {
		if (inbound == null) {
			return;
		}
		String product = productPrefix != null ? productPrefix : "CA";
		boolean correction = isCorrection(inbound);
		if (event == MatchStatusEvent.UNMATCHED) {
			if (isReversal(inbound)) {
				releaseReversalWithoutUnmatch(inbound);
				return;
			}
			releasePriorTrade(inbound, sessionID, product);
			return;
		}
		if (!DealerTradeMatchEligibility.isEligibleForMatchStatus(inbound)) {
			log.debug("Two-party match skipped: customer, affiliate, or locked-in trade.");
			return;
		}
		if (correction) {
			releasePriorTrade(inbound, sessionID, product);
		}
		if (isForceUnmatchedPrice(inbound)) {
			log.info("Two-party match: LastPx 888 — trade left unmatched.");
			return;
		}
		String finraTradeId = stringField(ackMsg, 1003);
		String controlDate = stringField(ackMsg, 22011);
		TwoPartyMatchBook.OpenTrade mine = twoPartyMatchBook.create(inbound, sessionID, product, finraTradeId, controlDate);
		if (mine == null) {
			log.info("Two-party match: trade not comparable (need executing MPID, contra MPID, security, qty, price, trade date).");
			return;
		}
		mine.finraTradeReportId = stringField(ackMsg, 571);
		if (!correction) {
			sendAllegeToContra(mine);
		}
		int fillCount = 0;
		while (mine.hasRemaining()) {
			TwoPartyMatchBook.ContraTake take = twoPartyMatchBook.takeContra(mine);
			if (take == null) {
				break;
			}
			TwoPartyMatchBook.OpenTrade other = take.other;
			java.math.BigDecimal fillQty = take.fillQty;
			String matchId = twoPartyMatchBook.allocateMatchId(product, true);
			// Record fill first so a side that just reaches remaining=0 can emit SPMA for every leg.
			twoPartyMatchBook.rememberFill(mine, other, matchId, fillQty);
			sendMatchStatusesForFill(mine, other, matchId, fillQty, sessionID);
			fillCount++;
			log.info("Two-party match: {} 22028={} fillQty={} (mineRemaining={}, otherRemaining={}).",
					product, matchId, fillQty.toPlainString(),
					mine.remainingQty.toPlainString(), other.remainingQty.toPlainString());
		}
		if (mine.hasRemaining()) {
			String why = fillCount == 0 ? twoPartyMatchBook.explainUnmatched(mine)
					: ("partial fill; remainingQty=" + mine.remainingQty.toPlainString() + " waiting for more contra");
			twoPartyMatchBook.park(mine);
			log.info("Two-party match: parked {} trade {} ({} side {} vs {}). Unmatched reason: {}. Waiting for the other gateway.",
					product, mine.tradeId, mine.executingMpid, mine.executingSide, mine.contraMpid, why);
		} else if (fillCount > 0) {
			if (fillCount > 1) {
				log.info("Two-party match: {} trade {} fully matched Many-to-One/One-to-Many across {} fill(s) (security={}).",
						product, mine.tradeId, fillCount, mine.security);
			} else {
				log.info("Two-party match: {} trade {} fully matched across {} fill(s).", product, mine.tradeId, fillCount);
			}
		}
	}

	/**
	 * Drops the referenced report. Every fill counterparty is unmatched (573=1) and residual qty
	 * is restored so One-to-Many / Many-to-One legs reopen correctly.
	 */
	private void releasePriorTrade(TradeCaptureReport inbound, SessionID sessionID, String product)
			throws InterruptedException {
		TwoPartyMatchBook.OpenTrade prior = twoPartyMatchBook.findReferenced(inbound);
		if (prior == null) {
			log.debug("Two-party match: no open or matched trade for this cancel, reversal, or correction.");
			return;
		}
		java.util.List<TwoPartyMatchBook.OpenTrade> cps = new java.util.ArrayList<TwoPartyMatchBook.OpenTrade>(prior.counterparties);
		if (cps.isEmpty() && prior.counterparty != null) {
			cps.add(prior.counterparty);
		}
		boolean hadFills = !cps.isEmpty();
		twoPartyMatchBook.forget(prior);
		for (TwoPartyMatchBook.OpenTrade other : cps) {
			twoPartyMatchBook.restoreFillQty(other, prior);
			twoPartyMatchBook.forget(other);
			String unmatchId = twoPartyMatchBook.allocateMatchId(product, false);
			sendMatchToBoth(prior, other, unmatchId, false, sessionID);
			log.info("Two-party match: {} 573=1 22028={} sent to {} and {}.", product, unmatchId, prior.sessionID,
					other.sessionID);
			if (other.remainingQty.signum() <= 0 && other.originalQty.signum() > 0 && other.fills.isEmpty()) {
				other.remainingQty = other.originalQty;
			}
			twoPartyMatchBook.park(other);
			log.info("Two-party match: {} trade {} is open again after the other side unmatched (remaining={}).",
					product, other.tradeId, other.remainingQty.toPlainString());
		}
		if (!hadFills) {
			log.debug("Two-party match: released open unmatched trade {} with no counterparties.", prior.tradeId);
		}
	}

	private void sendMatchToBoth(TwoPartyMatchBook.OpenTrade left, TwoPartyMatchBook.OpenTrade right, String matchId,
			boolean matched, SessionID delaySession) throws InterruptedException {
		sendMatchToBoth(left, right, matchId, matched, null, delaySession);
	}

	private void sendMatchToBoth(TwoPartyMatchBook.OpenTrade left, TwoPartyMatchBook.OpenTrade right, String matchId,
			boolean matched, java.math.BigDecimal lastQty, SessionID delaySession) throws InterruptedException {
		int delay = matchStatusAckDelaySecsEffective(delaySession);
		if (delay > 0) {
			Thread.sleep(delay * 1000L);
		}
		sendMatchStatusToParty(left, matchId, matched, lastQty);
		sendMatchStatusToParty(right, matchId, matched, lastQty);
	}

	/**
	 * Emit Match Status for this fill slice to both legs. JPMB is suppressed inside
	 * {@link #sendMatchStatusToParty}; JPMS always gets SPMA/CAMA/TSMA with LastQty=fillQty
	 * (including when the JPMS trade still has residual — one MA per fill for 1:N).
	 * Lifecycle markMatched still waits until that JPMS trade's remaining hits zero.
	 */
	private void sendMatchStatusesForFill(TwoPartyMatchBook.OpenTrade mine, TwoPartyMatchBook.OpenTrade other,
			String matchId, java.math.BigDecimal fillQty, SessionID delaySession) throws InterruptedException {
		int delay = matchStatusAckDelaySecsEffective(delaySession);
		if (delay > 0) {
			Thread.sleep(delay * 1000L);
		}
		sendMatchStatusToParty(mine, matchId, true, fillQty);
		sendMatchStatusToParty(other, matchId, true, fillQty);
	}

	private void sendMatchStatusToParty(TwoPartyMatchBook.OpenTrade party, String matchId, boolean matched) {
		sendMatchStatusToParty(party, matchId, matched, null);
	}

	/** Match Status (SPMA/CAMA/TSMA) is limited to JPMS sessions for now. */
	private static boolean isJpmsMatchStatusTarget(SessionID sid) {
		if (sid == null || sid.getTargetCompID() == null) {
			return false;
		}
		return "JPMS".equalsIgnoreCase(sid.getTargetCompID().trim());
	}

	private void sendMatchStatusToParty(TwoPartyMatchBook.OpenTrade party, String matchId, boolean matched,
			java.math.BigDecimal lastQtyOverride) {
		if (party == null || party.sessionID == null || party.inbound == null) {
			return;
		}
		if (!isJpmsMatchStatusTarget(party.sessionID)) {
			log.info("Two-party match: suppressed {}MA to {} (Match Status JPMS-only for now; 573={}, 1003={}, 22028={}).",
					party.product != null ? party.product : "?", party.sessionID, matched ? "0" : "1", party.tradeId,
					matchId);
			return;
		}
		if (!sendMatchStatusAckEffective(party.sessionID)) {
			return;
		}
		try {
			TradeCaptureReport ma = new TradeCaptureReport();
			String product = party.product != null ? party.product : "CA";
			ma.setField(new StringField(1011, product + "MA"));
			ma.setField(new TradeReportID(getTrdRptID()));
			if (party.controlDate != null) {
				ma.setField(new StringField(22011, party.controlDate));
			} else {
				ma.setField(new StringField(22011, getControlDate()));
			}
			if (party.tradeId != null) {
				ma.setField(new StringField(1003, party.tradeId));
			}
			ma.setField(new StringField(22027, getControlDate()));
			ma.setField(new StringField(22028, matchId));
			ma.setField(new TradeReportTransType(3));
			ma.setField(new IntField(856, 2));
			ma.setField(new MatchStatus(matched ? '0' : '1'));
			ma.setField(new PreviouslyReported(false));
			copyMaSpecFieldsFromInbound(ma, party.inbound);
			if (lastQtyOverride != null && lastQtyOverride.signum() > 0) {
				ma.setField(new LastQty(lastQtyOverride.doubleValue()));
			}
			ma.reverseRoute(party.inbound.getHeader());
			ensureMAHasTwoSidesWithStructure(ma, party.inbound);
			stripNonMaRootScalars(ma);
			prepareOutboundAeForWire(ma);
			Session.sendToTarget(ma, party.sessionID);
			log.info("Sent Match Status {} to {} (573={}, 1003={}, 22028={}, LastQty={}).", product + "MA", party.sessionID,
					matched ? "0" : "1", party.tradeId, matchId,
					lastQtyOverride != null ? lastQtyOverride.toPlainString() : party.qty);
			if (matched && !party.hasRemaining() && party.clientTradeReportId != null) {
				matchStatusContextStore.markMatched(party.clientTradeReportId, matchId);
				try {
					compliancePipeline.getLifecycleEngine().markMatched(party.clientTradeReportId, party.sessionID);
				} catch (Exception e) {
					log.trace("markMatched lifecycle: {}", e.getMessage());
				}
			}
		} catch (Exception e) {
			log.warn("Two-party match send to {} failed: {}", party.sessionID, e.getMessage(), e);
		}
	}

	/** FINRA does not document an Unmatched message for a reversal. Drop the pair and leave the other trade open. */
	private void releaseReversalWithoutUnmatch(TradeCaptureReport inbound) {
		TwoPartyMatchBook.OpenTrade prior = twoPartyMatchBook.findReferenced(inbound);
		if (prior == null) {
			log.info("Two-party match: reversal has no open or matched trade. No Unmatched message sent.");
			return;
		}
		TwoPartyMatchBook.OpenTrade other = prior.counterparty;
		twoPartyMatchBook.forget(prior);
		if (other != null) {
			twoPartyMatchBook.forget(other);
			twoPartyMatchBook.park(other);
		}
		log.info("Two-party match: reversal of {} does not generate an Unmatched message. Contra trade {} left open.",
				prior.tradeId, other == null ? "none" : other.tradeId);
	}

	/** SPAL/CAAL/TSAL to the contra gateway so a later cancel or correction copy has an allege TradeReportID. */
	private void sendAllegeToContra(TwoPartyMatchBook.OpenTrade trade) {
		if (trade == null || trade.inbound == null) {
			return;
		}
		SessionID dest = findGatewaySession(trade.contraMpid, trade.product);
		if (dest == null) {
			log.info("Allege skipped: no {} session for contra {}.", trade.product, trade.contraMpid);
			return;
		}
		try {
			TradeCaptureReport allege = (TradeCaptureReport) trade.inbound.clone();
			String allegeId = getTrdRptID();
			allege.setField(new StringField(1011, trade.product + "AL"));
			allege.setField(new TradeReportID(allegeId));
			try {
				allege.removeField(572);
			} catch (Exception ignored) {
			}
			try {
				allege.removeField(58);
			} catch (Exception ignored) {
			}
			if (trade.tradeId != null) {
				allege.setField(new StringField(1003, trade.tradeId));
			}
			if (trade.controlDate != null) {
				allege.setField(new StringField(22011, trade.controlDate));
			}
			routeToSession(allege, dest);
			prepareOutboundAeForWire(allege);
			Session.sendToTarget(allege, dest);
			trade.contraSessionID = dest;
			trade.allegeToContraReportId = allegeId;
			log.info("Sent {} to {} (571={}).", trade.product + "AL", dest, allegeId);
		} catch (Exception e) {
			log.warn("Allege to {} failed: {}", trade.contraMpid, e.getMessage(), e);
		}
	}

	/**
	 * Cancel and correction confirmations are also sent to the contra.
	 * Tag 572 on that copy is the TradeReportID from the allege previously sent to them.
	 */
	private void sendContraConfirmationCopy(TradeCaptureReport reporterAck, TradeCaptureReport inboundSnapshot) {
		if (!twoPartyMatchEnabled() || reporterAck == null || inboundSnapshot == null) {
			return;
		}
		try {
			TwoPartyMatchBook.OpenTrade prior = twoPartyMatchBook.findReferenced(inboundSnapshot);
			if (prior == null) {
				log.info("Contra confirmation copy skipped: original trade was not found.");
				return;
			}
			SessionID dest = prior.contraSessionID;
			if (dest == null && prior.counterparty != null) {
				dest = prior.counterparty.sessionID;
			}
			if (dest == null) {
				dest = findGatewaySession(prior.contraMpid, prior.product);
			}
			if (dest == null) {
				log.info("Contra confirmation copy skipped: no session for {}.", prior.contraMpid);
				return;
			}
			TradeCaptureReport copy = (TradeCaptureReport) reporterAck.clone();
			String ref = prior.allegeToContraReportId;
			if (ref == null && prior.counterparty != null && prior.counterparty.finraTradeReportId != null) {
				ref = prior.counterparty.finraTradeReportId;
			}
			if (ref != null) {
				copy.setField(new TradeReportRefID(ref));
			}
			try {
				copy.removeField(58);
			} catch (Exception ignored) {
			}
			routeToSession(copy, dest);
			prepareOutboundAeForWire(copy);
			Session.sendToTarget(copy, dest);
			log.info("Sent contra copy of {} to {} (572={}).", stringField(copy, 1011), dest, ref);
		} catch (Exception e) {
			log.warn("Contra confirmation copy failed: {}", e.getMessage(), e);
		}
	}

	private SessionID findGatewaySession(String mpid, String product) {
		if (settings == null || mpid == null || product == null) {
			return null;
		}
		try {
			Iterator<SessionID> it = settings.sectionIterator();
			while (it.hasNext()) {
				SessionID id = it.next();
				if (mpid.equalsIgnoreCase(id.getTargetCompID()) && product.equalsIgnoreCase(id.getSenderSubID())) {
					return id;
				}
			}
		} catch (Exception e) {
			log.trace("findGatewaySession: {}", e.getMessage());
		}
		return null;
	}

	private void routeToSession(TradeCaptureReport msg, SessionID dest) {
		msg.getHeader().setField(new BeginString(dest.getBeginString()));
		msg.getHeader().setField(new SenderCompID(dest.getSenderCompID()));
		msg.getHeader().setField(new TargetCompID(dest.getTargetCompID()));
		if (dest.getSenderSubID() != null && !dest.getSenderSubID().isEmpty()) {
			msg.getHeader().setField(new SenderSubID(dest.getSenderSubID()));
		}
		if (dest.getTargetSubID() != null && !dest.getTargetSubID().isEmpty()) {
			msg.getHeader().setField(new TargetSubID(dest.getTargetSubID()));
		}
		msg.getHeader().setField(new MsgType(MsgType.TRADE_CAPTURE_REPORT));
	}

	private static boolean isReversal(TradeCaptureReport inbound) {
		try {
			if (inbound.getTradeReportTransType().getValue() == 4) {
				return true;
			}
		} catch (FieldNotFound ignored) {
		}
		return inbound.isSetField(22009);
	}

	private static boolean isCorrection(TradeCaptureReport inbound) {
		try {
			return inbound.getTradeReportTransType().getValue() == 2;
		} catch (FieldNotFound e) {
			return false;
		}
	}

	private static boolean isForceUnmatchedPrice(TradeCaptureReport inbound) {
		try {
			return inbound.isSetField(31) && inbound.getLastPx().getValue() == 888d;
		} catch (FieldNotFound e) {
			return false;
		}
	}

	private static String stringField(TradeCaptureReport msg, int tag) {
		if (msg == null) {
			return null;
		}
		try {
			if (!msg.isSetField(tag)) {
				return null;
			}
			String v = msg.getField(new StringField(tag)).getValue();
			if (v == null || v.trim().isEmpty()) {
				return null;
			}
			return v.trim();
		} catch (FieldNotFound e) {
			return null;
		}
	}

	private void processingTradeMatchStatus(TradeCaptureReport req, SessionID sessionID,
			MatchStatusContextStore.MatchStatusContext ctx, boolean unmatched) throws FieldNotFound, SessionNotFound {
		TradeCaptureReport ma = new TradeCaptureReport();

		boolean matched = !unmatched;
		try {
			if (req.isSetField(31) && 888 == req.getLastPx().getValue()) {
				matched = false;
			}
		} catch (FieldNotFound ignored) {
		}

		String product = ctx.productPrefix != null ? ctx.productPrefix : "CA";
		String matchTradeId = ctx.matchTradeId;
		if (matchTradeId == null || matchTradeId.trim().isEmpty()) {
			matchTradeId = matchStatusContextStore.resolveOrAllocateMatchTradeId(ctx.clientTradeReportId);
		}

		ma.setField(new StringField(1011, product + "MA"));
		ma.setField(new TradeReportID(getTrdRptID()));
		if (ctx.controlDate != null) {
			ma.setField(new StringField(22011, ctx.controlDate));
		} else {
			ma.setField(new StringField(22011, getControlDate()));
		}
		String tradeIdOnWire = null;
		if (ctx.tradeId != null && !ctx.tradeId.trim().isEmpty()) {
			tradeIdOnWire = ctx.tradeId.trim();
			ma.setField(new StringField(1003, tradeIdOnWire));
		}
		ma.setField(new StringField(22027, getControlDate()));
		// FINRA RT SPMA: MatchTradeID (22028) equals TradeID (1003) when TradeID is present.
		ma.setField(new StringField(22028,
				tradeIdOnWire != null ? tradeIdOnWire : matchTradeId));
		ma.setField(new TradeReportTransType(3));
		ma.setField(new IntField(856, 2));
		ma.setField(new MatchStatus(matched ? '0' : '1'));
		ma.setField(new PreviouslyReported(false));

		copyMaSpecFieldsFromInbound(ma, req);
		ma.reverseRoute(req.getHeader());
		ensureMAHasTwoSidesWithStructure(ma, req);
		stripNonMaRootScalars(ma);
		prepareOutboundAeForWire(ma);
		Session.sendToTarget(ma, sessionID);
		log.info("Sent Match Status {} for product {} (573={}).", product + "MA", product, matched ? "0" : "1");

		if (matched) {
			String persistedMatchId = tradeIdOnWire != null ? tradeIdOnWire : matchTradeId;
			matchStatusContextStore.markMatched(ctx.clientTradeReportId, persistedMatchId);
			try {
				compliancePipeline.getLifecycleEngine().markMatched(ctx.clientTradeReportId, sessionID);
			} catch (Exception e) {
				log.trace("markMatched lifecycle: {}", e.getMessage());
			}
		} else {
			ctx.matched = false;
		}
	}

	/** §5.1.11 — echo SettlDate, Instrument, LastQty/LastPx/TradeDate/TransactTime from inbound scalars only. */
	private void copyMaSpecFieldsFromInbound(TradeCaptureReport ma, TradeCaptureReport inbound) {
		try {
			if (inbound.isSetField(64)) {
				ma.setField(new SettlDate(inbound.getSettlDate().getValue()));
			}
			if (inbound.isSetField(32)) {
				ma.setField(new LastQty(inbound.getLastQty().getValue()));
			}
			if (inbound.isSetField(31)) {
				ma.setField(new LastPx(inbound.getLastPx().getValue()));
			}
			if (inbound.isSetField(75)) {
				ma.setField(new TradeDate(inbound.getTradeDate().getValue()));
			}
			if (inbound.isSetField(60)) {
				ma.setField(new TransactTime(inbound.getTransactTime().getValue()));
			}
			String securityId = null;
			if (inbound.isSetField(48)) {
				securityId = inbound.getField(new StringField(48)).getValue();
			}
			if (securityId == null || securityId.trim().isEmpty()) {
				return;
			}
			securityId = securityId.trim();

			// Echo inbound SecurityID (48) on SPMA/CAMA/TSMA — same value Gateway sent on the trade request.
			String cusipOnWire = securityId;

			String altId = null;
			try {
				if (inbound.isSetField(455)) {
					String inboundAlt = inbound.getField(new StringField(455)).getValue();
					if (inboundAlt != null && !inboundAlt.trim().isEmpty()) {
						altId = inboundAlt.trim();
					}
				} else if (inbound.isSetField(454)) {
					TradeCaptureReport.NoSecurityAltID altGrp = new TradeCaptureReport.NoSecurityAltID();
					inbound.getGroup(1, altGrp);
					if (altGrp.isSetField(455)) {
						String inboundAlt = altGrp.getField(new StringField(455)).getValue();
						if (inboundAlt != null && !inboundAlt.trim().isEmpty()) {
							altId = inboundAlt.trim();
						}
					}
				}
			} catch (Exception ignored) {
			}
			if (altId == null || altId.isEmpty()) {
				// Symbol was reported in 48, or no alt present — keep symbol value on 455.
				altId = securityId;
			}

			Instrument outInst = new Instrument();
			outInst.set(new SecurityID(cusipOnWire));
			outInst.set(new SecurityIDSource(SecurityIDSource.CUSIP));
			outInst.set(new NoSecurityAltID(1));
			TradeCaptureReport.NoSecurityAltID alt = new TradeCaptureReport.NoSecurityAltID();
			alt.set(new SecurityAltIDSource(FinraSecurityIDSource.SYMBOL));
			alt.set(new SecurityAltID(altId));
			outInst.addGroup(alt);
			ma.set(outInst);
		} catch (Exception e) {
			log.trace("copyMaSpecFieldsFromInbound: {}", e.getMessage());
		}
	}

	/** §5.1.11 root scalars only — strip anything copied from inbound that is not in the spec table. */
	private void stripNonMaRootScalars(TradeCaptureReport msg) {
		final int[] allowed = {
			1011, 571, 22011, 1003, 22027, 22028, 487, 856, 573, 570, 64,
			48, 22, 454, 455, 456, 32, 31, 75, 60, 552, 797
		};
		try {
			for (int tag = 1; tag <= 23000; tag++) {
				if (tag == 552 || FinraAeBodyReorderUtil.isNoSidesOnlyBodyTag(tag)) {
					continue;
				}
				if (!msg.isSetField(tag)) {
					continue;
				}
				boolean ok = false;
				for (int a : allowed) {
					if (a == tag) {
						ok = true;
						break;
					}
				}
				if (!ok) {
					try {
						msg.removeField(tag);
					} catch (Exception ignored) {
					}
				}
			}
		} catch (Exception e) {
			log.trace("stripNonMaRootScalars: {}", e.getMessage());
		}
	}

	private void ensureMAHasTwoSidesWithStructure(TradeCaptureReport ma, TradeCaptureReport inbound) {
		try {
			MaSideParties parties = extractMaPartiesFromInbound(inbound);
			FinraAeBodyReorderUtil.clearNoSides(ma);
			ma.addGroup(buildSidesGroup(parties.executingSide, parties.executingMpid, 1));
			ma.addGroup(buildSidesGroup(parties.contraSide, parties.contraMpid, 17));
			ma.setField(new NoSides(2));
			log.debug("ensureMAHasTwoSidesWithStructure: set exactly two sides for MA (552=2).");
		} catch (Exception e) {
			log.trace("ensureMAHasTwoSidesWithStructure: {}", e.getMessage());
			try {
				FinraAeBodyReorderUtil.clearNoSides(ma);
				ma.addGroup(buildSidesGroup('2', "JPMS", 1));
				ma.addGroup(buildSidesGroup('1', "BCAP", 17));
				ma.setField(new NoSides(2));
			} catch (Exception ignored) {
			}
		}
	}

	private static final class MaSideParties {
		char executingSide = '2';
		String executingMpid = "JPMS";
		char contraSide = '1';
		String contraMpid = "BCAP";
	}

	private MaSideParties extractMaPartiesFromInbound(TradeCaptureReport inbound) {
		MaSideParties p = new MaSideParties();
		try {
			int n = inbound.getNoSides().getValue();
			for (int i = 1; i <= n; i++) {
				TradeCaptureReport.NoSides side = new TradeCaptureReport.NoSides();
				inbound.getGroup(i, side);
				char sideVal = p.executingSide;
				try {
					if (side.isSetField(54)) {
						sideVal = side.getSide().getValue();
					}
				} catch (FieldNotFound ignored) {
				}
				int parties = 0;
				try {
					parties = side.getParties().getNoPartyIDs().getValue();
				} catch (FieldNotFound ignored) {
					continue;
				}
				for (int j = 1; j <= parties; j++) {
					TradeCaptureReport.NoSides.NoPartyIDs party = new TradeCaptureReport.NoSides.NoPartyIDs();
					side.getGroup(j, party);
					try {
						int role = party.getPartyRole().getValue();
						String mpid = party.getPartyID().getValue();
						if (role == 17 && mpid != null && !mpid.trim().isEmpty()) {
							p.contraMpid = mpid.trim();
							p.contraSide = sideVal;
						} else if (role == 1 && mpid != null && !mpid.trim().isEmpty()) {
							p.executingMpid = mpid.trim();
							p.executingSide = sideVal;
						}
					} catch (FieldNotFound ignored) {
					}
				}
			}
		} catch (FieldNotFound ignored) {
		}
		return p;
	}

	private String getMatchControlNo(String productPrefix, boolean matched) {
		String prefix;
		if ("CA".equalsIgnoreCase(productPrefix)) {
			prefix = matched ? "2" : "221";
		} else if ("TS".equalsIgnoreCase(productPrefix)) {
			prefix = matched ? "7" : "721";
		} else {
			prefix = matched ? "1" : "121";
		}
		long id = nextID++ % 10000000L;
		return String.format("%s%07d", prefix, id);
	}
	
	//Allege
	private void processingAllege(TradeCaptureReport reqTrdCapRpt, SessionID sessionID, String securityType, String messageEventSource) {

		TradeCaptureReport resTrdCapRpt = new TradeCaptureReport();
	//	log.info("Processing ALLEGE request....");
		try {
			resTrdCapRpt = (TradeCaptureReport) reqTrdCapRpt.clone();
			resTrdCapRpt.setField(new TradeReportRefID(reqTrdCapRpt.getTradeReportID().getValue())); // TradeReportRefID

			resTrdCapRpt.setField(new MessageEventSource(messageEventSource)); // MessageEventSource
			resTrdCapRpt.setField(new TradeReportID(getTrdRptID())); // TradeReportID
			resTrdCapRpt.setField(new StringField(22011, getControlDate()));// ControlDate
			resTrdCapRpt.setField(new TradeID(getFinraControlNo(securityType)));// TradeID

			if(messageEventSource.contains("AL"))
				resTrdCapRpt.removeField(572);
			removeOrderIDFromTradeCaptureReport(resTrdCapRpt);
			ensureResponseHasSides(resTrdCapRpt);
			ensureMandatoryFieldsForAE(resTrdCapRpt);
			ensureExpectedFieldsForInitiator(resTrdCapRpt);
			
			quickfix.fix44.TradeCaptureReport.NoSides sidesGroup = new quickfix.fix44.TradeCaptureReport.NoSides();
			String targetCompID = resTrdCapRpt.getHeader().getField(new StringField(56)).getValue();
			
		//	log.info("NoSide :: ["+resTrdCapRpt.getNoSides().getValue()+"]");
			for(int grpIndex = 1; grpIndex<= resTrdCapRpt.getNoSides().getValue(); grpIndex += 1) {
				
				// get 'grpIndex' sidesGroup
				resTrdCapRpt.getGroup(grpIndex, sidesGroup);
				
				// NoPartyIds subgroup
				quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs partyIdsGroup = new quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs();
				
			//	log.info("NoPartyIDs :: ["+sidesGroup.getParties().getNoPartyIDs().getValue()+"]");
				for(int partyIndex =1;  partyIndex <= sidesGroup.getParties().getNoPartyIDs().getValue(); partyIndex +=1 ) {
					
					// get 'partyIndex' partyIdsGroup from sidesGroup
					sidesGroup.getGroup(partyIndex, partyIdsGroup);					
		//			log.info("Before :: PartyID ["+partyIdsGroup.getPartyID().getValue()+"]   PartyRole ["+partyIdsGroup.getPartyRole().getValue()+"]");
					
					if(17 == partyIdsGroup.getPartyRole().getValue()) {						
						targetCompID = partyIdsGroup.getPartyID().getValue(); // changing target comp id with CPID						
						log.info("Existing TargetCompID [ "+ resTrdCapRpt.getHeader().getField(new StringField(56)).getValue()+" ] \tContra Party / Setting as new TargetCompID [ "+ targetCompID+" ]");						
						resTrdCapRpt.getHeader().setField(new TargetCompID(targetCompID));
					}
				}
			}

			log.debug("Changed TargetCompID :: "+ resTrdCapRpt.getHeader().getField(new StringField(56)).getValue());

			GatewayAllocQtyEcho.copyInboundPricingToReportingSide(reqTrdCapRpt, resTrdCapRpt);
			GatewayAllocQtyEcho.stripRootLevelPricingTags(resTrdCapRpt);
			reorderAckBodyAfterStrip(resTrdCapRpt);
			for( final Iterator<SessionID> i = settings.sectionIterator(); i.hasNext(); ) {
			  final SessionID id = i.next();
			  if( id.getTargetCompID().startsWith(targetCompID) && id.getTargetSubID().startsWith(resTrdCapRpt.getHeader().getField(new StringField(57)).getValue()) ) {
				// settings.setString( id, "SocketConnectHost", "123.101.202.010" );
				 Session.sendToTarget(resTrdCapRpt, id);				  
			  }					  
			}			
			// Session.sendToTarget(resTrdCapRpt, "FNRA", targetCompID);			
			// Session.sendToTarget(message, senderCompID 49, targetCompID 56);
			// Session.sendToTarget(resTrdCapRpt, reqTrdCapRpt.getHeader().getField(new StringField(49)).getValue(), reqTrdCapRpt.getHeader().getField(new StringField(56)).getValue());			
			
		} catch (SessionNotFound sessionNotFound) {
			sessionNotFound.printStackTrace();
		} catch (FieldNotFound ex) {
			log.error("ERROR :: ",ex);
			java.util.logging.Logger.getLogger(WizFixApplication.class.getName()).log(Level.SEVERE, null, ex);
		}
		
	}
	
	private void processingAllegeOld(TradeCaptureReport reqTrdCapRpt, SessionID sessionID, String securityType, String messageEventSource) {

		TradeCaptureReport resTrdCapRpt = new TradeCaptureReport();
	//	log.info("Processing ALLEGE request....");
		try {
			resTrdCapRpt = reqTrdCapRpt;
			resTrdCapRpt.setField(new TradeReportRefID(reqTrdCapRpt.getTradeReportID().getValue())); // TradeReportRefID

			resTrdCapRpt.setField(new MessageEventSource(messageEventSource)); // MessageEventSource
			resTrdCapRpt.setField(new TradeReportID(getTrdRptID())); // TradeReportID
			resTrdCapRpt.setField(new StringField(22011, getControlDate()));// ControlDate
			resTrdCapRpt.setField(new TradeID(getFinraControlNo(securityType)));// TradeID

			//resTrdCapRpt.setField(new TradeReportTransType(TradeReportTransType.NEW));
			//resTrdCapRpt.setField(new TradeReportType(TradeReportType.ALLEGED));
			if(messageEventSource.contains("AL"))
				resTrdCapRpt.removeField(572);
			removeOrderIDFromTradeCaptureReport(resTrdCapRpt);
			ensureResponseHasSides(resTrdCapRpt);
			ensureMandatoryFieldsForAE(resTrdCapRpt);
			ensureExpectedFieldsForInitiator(resTrdCapRpt);
			
			// NoSide group
			quickfix.fix44.TradeCaptureReport.NoSides sidesGroup = new quickfix.fix44.TradeCaptureReport.NoSides();
			
			String rpid="", cpid="JPMS";
			Character rpidSide=null, cpidSide=null;
						
			log.info("NoSide :: ["+resTrdCapRpt.getNoSides().getValue()+"]");
			for(int grpIndex = 1; grpIndex<= resTrdCapRpt.getNoSides().getValue(); grpIndex += 1) {
				// get 'grpIndex' sidesGroup
				resTrdCapRpt.getGroup(grpIndex, sidesGroup);
				// sidesGroup.removeField(54);
				
				// NoPartyIds subgroup
				quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs partyIdsGroup = new quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs();
				
				log.debug("NoPartyIDs :: ["+sidesGroup.getParties().getNoPartyIDs().getValue()+"]");
				for(int partyIndex =1;  partyIndex <= sidesGroup.getParties().getNoPartyIDs().getValue(); partyIndex +=1 ) {
					
					// get 'partyIndex' partyIdsGroup from sidesGroup
					sidesGroup.getGroup(partyIndex, partyIdsGroup);					
					log.debug("Before :: PartyID ["+partyIdsGroup.getPartyID().getValue()+"]   PartyRole ["+partyIdsGroup.getPartyRole().getValue()+"]");
					
					if(17 == partyIdsGroup.getPartyRole().getValue()) {
						
						rpid = partyIdsGroup.getPartyID().getValue();
						
						if(sidesGroup.getSide().getValue() == '1'){
							rpidSide = '2';
							cpidSide = '1';
						}else {
							rpidSide = '1';
							cpidSide = '2';
						}
																	
					}					
										
				}
				sidesGroup.removeGroup(partyIdsGroup);
								
			}
			resTrdCapRpt.removeGroup(sidesGroup);
			
			resTrdCapRpt.addGroup( buildSidesGroup(rpidSide, rpid, 1));
			
			resTrdCapRpt.addGroup( buildSidesGroup(cpidSide, cpid, 17));

			GatewayAllocQtyEcho.copyInboundPricingToReportingSide(reqTrdCapRpt, resTrdCapRpt);
			GatewayAllocQtyEcho.stripRootLevelPricingTags(resTrdCapRpt);
			Session.sendToTarget(resTrdCapRpt, sessionID);
			
		} catch (SessionNotFound sessionNotFound) {
			sessionNotFound.printStackTrace();
		} catch (FieldNotFound ex) {
			log.error("ERROR :: ",ex);
			java.util.logging.Logger.getLogger(WizFixApplication.class.getName()).log(Level.SEVERE, null, ex);
		}
		
	}
	
	/**
	 * Strip illegal root 12/13/80; rebuild outbound AE body tag order per FINRA v2.1.
	 * §5.1.6 SPEN — {@link FinraSpAckBodyReorder}; §5.2.2 TSEN — {@link FinraTsAckBodyReorder}; §5.1.6 CAEN — {@link FinraCaenBodyReorder}.
	 * Non-EN acks: TS → {@link FinraTsAckBodyReorder}; SP/CA → {@link FinraTraceAeAckBodyReorder} (SP trailing differs from CA).
	 */
	private void applyAePricingEchoAndFinraCaenOrder(TradeCaptureReport req, TradeCaptureReport res) {
		prepareOutboundAeForWire(res);
	}

	/** After pricing strip on cancel/reversal/allege responses: same wire layout as EN first send / 43=Y resend. */
	private void reorderAckBodyAfterStrip(TradeCaptureReport msg) {
		prepareOutboundAeForWire(msg);
	}

	/**
	 * Ensure mandatory FIX / FINRA TRACE fields are present on outgoing AE (TradeCaptureReport) to Trace gateway (initiator).
	 * Only applied to responses we send; never modifies incoming messages.
	 * Required per spec_required_tags: 571, 32, 31, 75, 60, 552, 48, 22, 64, 939 (+ conditional 487, 22011, etc.).
	 */
	private void ensureMandatoryFieldsForAE(TradeCaptureReport msg) {
		boolean isMa = false;
		try {
			String ev = msg.getField(new StringField(1011)).getValue();
			isMa = ev != null && ev.endsWith("MA");
		} catch (Exception ignored) {
		}
		try {
			if (!msg.isSetField(new SettlDate())) {
				try {
					msg.setField(new SettlDate(msg.getTradeDate().getValue()));
				} catch (FieldNotFound e) {
					msg.setField(new SettlDate(getControlDate()));
				}
				log.debug("ensureMandatoryFieldsForAE: set SettlDate(64) from TradeDate or ControlDate.");
			}
		} catch (Exception e) { log.trace("SettlDate check: {}", e.getMessage()); }
		if (!isMa) {
			try {
				if (!msg.isSetField(new TradeReportType())) {
					msg.setField(new TradeReportType(TradeReportType.SUBMIT));
					log.debug("ensureMandatoryFieldsForAE: set TradeReportType(939)=SUBMIT.");
				}
			} catch (Exception e) { log.trace("TradeReportType check: {}", e.getMessage()); }
			try {
				if (!msg.isSetField(new TradeReportTransType())) {
					msg.setField(new TradeReportTransType(TradeReportTransType.NEW));
					log.debug("ensureMandatoryFieldsForAE: set TradeReportTransType(487)=NEW.");
				}
			} catch (Exception e) { log.trace("TradeReportTransType check: {}", e.getMessage()); }
		}
		try {
			if (!msg.isSetField(new StringField(22011))) {
				msg.setField(new StringField(22011, getControlDate()));
				log.debug("ensureMandatoryFieldsForAE: set ControlDate(22011).");
			}
		} catch (Exception e) { log.trace("ControlDate check: {}", e.getMessage()); }
		if (!isMa) {
			try {
				if (!msg.isSetField(939)) {
					msg.setField(new IntField(939, 0)); // 939 per FINRA spec (report type / status)
					log.debug("ensureMandatoryFieldsForAE: set 939=0.");
				}
			} catch (Exception e) { log.trace("939 check: {}", e.getMessage()); }
		}
	}

	/** Fill default values for CAEN/SPEN/TSEN (and CACR/SPCR/TSCR) body fields when missing or blank so FIX engine and initiator accept. */
	private void ensureDefaultsForENResponse(TradeCaptureReport msg) {
		String eventSource = null;
		try { eventSource = msg.getField(new StringField(1011)).getValue(); } catch (Exception e) { return; }
		if (eventSource == null || eventSource.length() < 2) return;
		String suffix = eventSource.substring(eventSource.length() - 2);
		if (!"EN".equals(suffix) && !"CR".equals(suffix)) return;
		try {
			// 22 SecurityIDSource — default 8 (ISO 10962)
			if (!msg.isSetField(22)) msg.setField(new IntField(22, 8));
			// 31 LastPx — default 0
			if (!msg.isSetField(31)) msg.setField(new LastPx(0.0));
			// 32 LastQty — default 0
			if (!msg.isSetField(32)) msg.setField(new LastQty(0.0));
			// 48 SecurityID — default SYMBOL (Instrument)
			try {
				Instrument inst = new Instrument();
				msg.get(inst);
				if (!inst.isSetField(48) || inst.getSecurityID().getValue().trim().isEmpty()) {
					inst.set(new SecurityID("SYMBOL"));
					msg.set(inst);
				}
			} catch (Exception e) { log.trace("Instrument 48 default: {}", e.getMessage()); }
			// 60 TransactTime — default current UTC (format yyyyMMdd-HH:mm:ss.SSS to avoid Date/LocalDateTime mismatch)
			if (!msg.isSetField(60)) {
				java.text.SimpleDateFormat utc = new java.text.SimpleDateFormat("yyyyMMdd-HH:mm:ss.SSS");
				utc.setTimeZone(java.util.TimeZone.getTimeZone("UTC"));
				msg.setField(new StringField(60, utc.format(new Date())));
			}
			// 64 SettlDate — already set in ensureMandatoryFieldsForAE; fallback here if still missing
			if (!msg.isSetField(64)) msg.setField(new SettlDate(getControlDate()));
			// 75 TradeDate — default control date
			if (!msg.isSetField(75)) msg.setField(new TradeDate(getControlDate()));
			// 1003 FirmTradeID — default generated when missing or blank
			String secType = eventSource.length() >= 2 ? eventSource.substring(0, 2) : "CA";
			if (!msg.isSetField(1003)) msg.setField(new StringField(1003, getFinraControlNo(secType)));
			else try { if (msg.getField(new StringField(1003)).getValue().trim().isEmpty()) msg.setField(new StringField(1003, getFinraControlNo(secType))); } catch (Exception e) { }
		} catch (Exception e) { log.trace("ensureDefaultsForENResponse: {}", e.getMessage()); }
	}

	/** Fill default values for CAHX/SPHX/TSHX body fields when missing or blank so FIX engine and initiator accept. */
	private void ensureDefaultsForHXResponse(TradeCaptureReport msg) {
		String eventSource = null;
		try { eventSource = msg.getField(new StringField(1011)).getValue(); } catch (Exception e) { return; }
		if (eventSource == null || !eventSource.endsWith("HX")) return;
		try {
			if (!msg.isSetField(22)) msg.setField(new IntField(22, 8));
			if (!msg.isSetField(31)) msg.setField(new LastPx(0.0));
			if (!msg.isSetField(32)) msg.setField(new LastQty(0.0));
			try {
				Instrument inst = new Instrument();
				msg.get(inst);
				if (!inst.isSetField(48) || inst.getSecurityID().getValue().trim().isEmpty()) {
					inst.set(new SecurityID("SYMBOL"));
					msg.set(inst);
				}
			} catch (Exception e) { log.trace("Instrument 48 default HX: {}", e.getMessage()); }
			if (!msg.isSetField(60)) {
				java.text.SimpleDateFormat utc = new java.text.SimpleDateFormat("yyyyMMdd-HH:mm:ss.SSS");
				utc.setTimeZone(java.util.TimeZone.getTimeZone("UTC"));
				msg.setField(new StringField(60, utc.format(new Date())));
			}
			if (!msg.isSetField(64)) msg.setField(new SettlDate(getControlDate()));
			if (!msg.isSetField(75)) msg.setField(new TradeDate(getControlDate()));
			String secType = eventSource.length() >= 2 ? eventSource.substring(0, 2) : "CA";
			if (!msg.isSetField(1003)) msg.setField(new StringField(1003, getFinraControlNo(secType)));
			else try { if (msg.getField(new StringField(1003)).getValue().trim().isEmpty()) msg.setField(new StringField(1003, getFinraControlNo(secType))); } catch (Exception e) { }
		} catch (Exception e) { log.trace("ensureDefaultsForHXResponse: {}", e.getMessage()); }
	}

	/** Set initiator-expected fields (CAEN/SPEN/TSEN, CACR/SPCR/TSCR, CACX/SPCX/TSCX, CAHX/SPHX/TSHX) when missing. */
	private void ensureExpectedFieldsForInitiator(TradeCaptureReport msg) {
		String eventSource = null;
		try { eventSource = msg.getField(new StringField(1011)).getValue(); } catch (Exception e) { return; }
		if (eventSource == null || eventSource.length() < 2) return;
		String suffix = eventSource.substring(eventSource.length() - 2);
		if ("MA".equals(suffix)) {
			try {
				msg.setField(new TradeReportTransType(3)); // §5.1.11 CAMA: Release
				msg.setField(new IntField(856, 2)); // §5.1.11 CAMA: Accept
				if (!msg.isSetField(570)) {
					msg.setField(new StringField(570, "N"));
				}
				if (!msg.isSetField(22027)) {
					msg.setField(new StringField(22027, getControlDate()));
				}
				if (!msg.isSetField(573)) {
					msg.setField(new IntField(573, 0));
				}
			} catch (Exception e) {
				log.trace("ensureExpectedFieldsForInitiator MA: {}", e.getMessage());
			}
			return;
		}
		boolean isCX = "CX".equals(suffix);
		boolean isHX = "HX".equals(suffix);
		try {
			// 856 (TradeReportType) per response type: EN=0, CR=5, CX=6, HX=6 (samples); always set for initiator
			int tag856 = isCX ? 6 : (isHX ? 6 : ("CR".equals(suffix) ? 5 : 0));
			msg.setField(new IntField(856, tag856));
			// 570=N (PreviouslyReported) expected by initiator
			if (!msg.isSetField(570)) msg.setField(new StringField(570, "N"));
			if (isCX) {
				// CX: valid format has 1015=1, 22003=T, 22011 (always set)
				msg.setField(new IntField(1015, 1));
				if (!msg.isSetField(22003)) msg.setField(new StringField(22003, "T"));
				return;
			}
			// EN/CR/HX: initiator expects 1015=1 (always set, overwrite request value)
			msg.setField(new IntField(1015, 1));
			if (!msg.isSetField(9854)) msg.setField(new StringField(9854, "N"));
			if (!msg.isSetField(22003)) msg.setField(new StringField(22003, "T"));
			if (!msg.isSetField(22004)) msg.setField(new StringField(22004, "W"));
			if (!msg.isSetField(22005)) msg.setField(new StringField(22005, "N"));
			if (!msg.isSetField(22006)) msg.setField(new StringField(22006, "N"));
			if (!msg.isSetField(22009)) msg.setField(new StringField(22009, new SimpleDateFormat("HH:mm:ss").format(new Date())));
			if (!msg.isSetField(22011)) msg.setField(new StringField(22011, getControlDate()));
			if (!msg.isSetField(22013)) msg.setField(new StringField(22013, "N"));
			if (!msg.isSetField(22016)) msg.setField(new StringField(22016, "S1"));
			if (!isHX && !msg.isSetField(22036)) msg.setField(new StringField(22036, "BCAP"));
		} catch (Exception e) { log.trace("ensureExpectedFieldsForInitiator: {}", e.getMessage()); }
	}

	/**
	 * Ensure outgoing TradeCaptureReport has at least one NoSides group with Side (54), OrderID (37), party info
	 * so Trace gateway (initiator) does not reject. Only applied to responses we send to initiator.
	 */
	private void ensureResponseHasSides(TradeCaptureReport msg) {
		try {
			int n = msg.getNoSides().getValue();
			if (n >= 1) {
				quickfix.fix44.TradeCaptureReport.NoSides first = new quickfix.fix44.TradeCaptureReport.NoSides();
				msg.getGroup(1, first);
				boolean hasSide = first.isSetField(new Side());
				boolean hasOrderID = false;
				try { first.getField(new OrderID()); hasOrderID = true; } catch (FieldNotFound ignored) { }
				if (hasSide && hasOrderID) return;
				// First group missing Side(54) or OrderID(37); add one full group so JPMS gets required fields
			}
		} catch (FieldNotFound ignored) { }
		msg.addGroup(buildSidesGroup('1', "SIM", 1));
		log.debug("ensureResponseHasSides: added NoSides group with Side(54), OrderID(37), PartyID, PartyRole.");
	}

	/** Build NoSides group for outgoing AE to Trace gateway (initiator): Side(54), OrderID(37), PartyID, PartyRole. */
	private quickfix.fix44.TradeCaptureReport.NoSides buildSidesGroup(Character bsindicator, String partyID, int partyRole)
			{
		quickfix.fix44.TradeCaptureReport.NoSides sidesGroup = new quickfix.fix44.TradeCaptureReport.NoSides();
		try {
		sidesGroup.set(new Side(bsindicator));
		sidesGroup.set(new OrderID("NONE")); // 37=NONE expected by initiator (CAEN/CACR/CACX/CAHX samples)

		// NoPartyIds subgroup
		quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs partyIdsGroup = new quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs();

		partyIdsGroup.set(new PartyID(partyID));
		partyIdsGroup.set(new PartyRole(partyRole));
		partyIdsGroup.set(new PartyIDSource('C')); // 447 expected by initiator (C=General Identifier)
		sidesGroup.addGroup(partyIdsGroup);
		
		}catch (Exception ex) {
			log.error("ERROR :: ",ex);
			java.util.logging.Logger.getLogger(WizFixApplication.class.getName()).log(Level.SEVERE, null, ex);
			
		}
		return sidesGroup;

	}

	/**
	 * First side for CAEN/SPEN/TSEN: parties … 528=P → CommissionData(12,13)? → 58=UBS → NoAllocs(79,80).
	 * Per FIX 4.4, allocation quantity belongs under {@code NoSides.NoAllocs}; delimiter {@code AllocAccount} (79) must precede {@code AllocQty} (80).
	 */
	private quickfix.fix44.TradeCaptureReport.NoSides buildFirstSideForEN(Double commission, Character commType, Double allocQty,
			String allocAccount) {
		quickfix.fix44.TradeCaptureReport.NoSides sidesGroup = new quickfix.fix44.TradeCaptureReport.NoSides();
		sidesGroup.set(new Side('2'));
		sidesGroup.set(new OrderID("NONE"));
		quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs partyIdsGroup = new quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs();
		partyIdsGroup.set(new PartyID("JPMS"));
		partyIdsGroup.set(new PartyIDSource('C'));
		partyIdsGroup.set(new PartyRole(1));
		quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs.NoPartySubIDs subGrp = new quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs.NoPartySubIDs();
		subGrp.set(new PartySubID("T"));
		subGrp.set(new PartySubIDType(24));
		partyIdsGroup.addGroup(subGrp);
		sidesGroup.addGroup(partyIdsGroup);
		sidesGroup.set(new OrderCapacity('P'));
		if (commission != null || commType != null) {
			CommissionData cd = new CommissionData();
			if (commission != null) {
				cd.set(new Commission(commission.doubleValue()));
			}
			if (commType != null) {
				cd.set(new CommType(commType.charValue()));
			}
			sidesGroup.set(cd);
		}
		sidesGroup.set(new Text("UBS"));
		if (allocQty != null) {
			quickfix.fix44.TradeCaptureReport.NoSides.NoAllocs allocGrp = new quickfix.fix44.TradeCaptureReport.NoSides.NoAllocs();
			allocGrp.set(new AllocAccount(GatewayAllocQtyEcho.allocAccountForOutbound(allocAccount)));
			allocGrp.set(new AllocQty(allocQty.doubleValue()));
			sidesGroup.addGroup(allocGrp);
		}
		return sidesGroup;
	}

	/** Build second side for CAEN/SPEN/TSEN: 54=1, 37=NONE, 453=1, 448=BCAP, 447=C, 452=17. */
	private quickfix.fix44.TradeCaptureReport.NoSides buildSecondSideForEN() {
		return buildSidesGroup('1', "BCAP", 17);
	}

	/** Build first side for CAHX/SPHX/TSHX: 54=2, 37=NONE, 453=2 with 448=TEST,447=C,452=1 and 448=JPMB,447=C,452=7, then 528=P, 58=UBS. */
	private quickfix.fix44.TradeCaptureReport.NoSides buildFirstSideForHX() {
		quickfix.fix44.TradeCaptureReport.NoSides sidesGroup = new quickfix.fix44.TradeCaptureReport.NoSides();
		sidesGroup.set(new Side('2'));
		sidesGroup.set(new OrderID("NONE"));
		quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs party1 = new quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs();
		party1.set(new PartyID("TEST"));
		party1.set(new PartyIDSource('C'));
		party1.set(new PartyRole(1));
		sidesGroup.addGroup(party1);
		quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs party2 = new quickfix.fix44.TradeCaptureReport.NoSides.NoPartyIDs();
		party2.set(new PartyID("JPMB"));
		party2.set(new PartyIDSource('C'));
		party2.set(new PartyRole(7));
		sidesGroup.addGroup(party2);
		sidesGroup.set(new OrderCapacity('P'));
		sidesGroup.set(new Text("UBS"));
		return sidesGroup;
	}

	/** Build second side for CAHX/SPHX/TSHX: 54=1, 37=NONE, 453=1, 448=C, 447=C, 452=17. */
	private quickfix.fix44.TradeCaptureReport.NoSides buildSecondSideForHX() {
		return buildSidesGroup('1', "C", 17);
	}

	/** Remove body tags not in valid CAHX/SPHX/TSHX format. Valid sample has no 939, 22002, 22036. */
	private void removeTagsNotExpectedForHX(TradeCaptureReport msg) {
		String eventSource = null;
		try { eventSource = msg.getField(new StringField(1011)).getValue(); } catch (Exception e) { return; }
		if (eventSource == null || !eventSource.endsWith("HX")) return;
		try { msg.removeField(939); } catch (Exception e) { log.trace("Remove 939 from HX: {}", e.getMessage()); }
		try { msg.removeField(22002); } catch (Exception e) { log.trace("Remove 22002 from HX: {}", e.getMessage()); }
		try { msg.removeField(22036); } catch (Exception e) { log.trace("Remove 22036 from HX: {}", e.getMessage()); }
	}

	/**
	 * Removes all {@code NoSides} instances so {@code NoSides} (552) matches how many groups we add next.
	 * JPMS rejects 552 when it does not equal the actual repeating-group count (including leftover sides after partial replace).
	 */
	private void clearAllNoSides(TradeCaptureReport msg) {
		FinraAeBodyReorderUtil.clearNoSides(msg);
	}

	/** For CAHX/SPHX/TSHX: ensure 552=2 with two sides matching valid format (first side 453=2 TEST/JPMB, 528/58; second side C/17). */
	private void ensureHXHasTwoSidesWithStructure(TradeCaptureReport msg) {
		String eventSource = null;
		try { eventSource = msg.getField(new StringField(1011)).getValue(); } catch (Exception e) { return; }
		if (eventSource == null || !eventSource.endsWith("HX")) return;
		try {
			quickfix.fix44.TradeCaptureReport.NoSides firstSide = buildFirstSideForHX();
			quickfix.fix44.TradeCaptureReport.NoSides secondSide = buildSecondSideForHX();
			clearAllNoSides(msg);
			msg.addGroup(firstSide);
			msg.addGroup(secondSide);
			log.debug("ensureHXHasTwoSidesWithStructure: set exactly two sides for HX.");
		} catch (Exception e) { log.trace("ensureHXHasTwoSidesWithStructure: {}", e.getMessage()); }
	}

	/** Remove body tags not in valid EN/CR format (initiator expects exact tag set). Valid CAEN/SPEN/TSEN and CACR/SPCR/TSCR samples have no 939, 22002. */
	private void removeTagsNotExpectedForEN(TradeCaptureReport msg) {
		String eventSource = null;
		try { eventSource = msg.getField(new StringField(1011)).getValue(); } catch (Exception e) { return; }
		if (eventSource == null || eventSource.length() < 2) return;
		String suffix = eventSource.substring(eventSource.length() - 2);
		if (!"EN".equals(suffix) && !"CR".equals(suffix)) return;
		try { msg.removeField(939); } catch (Exception e) { log.trace("Remove 939: {}", e.getMessage()); }
		try { msg.removeField(22002); } catch (Exception e) { log.trace("Remove 22002: {}", e.getMessage()); }
	}

	/** For CAEN/SPEN/TSEN and CACR/SPCR/TSCR: ensure 552=2 with two sides matching valid format (first side 802/523/803/528/58, second side BCAP/17). */
	private void ensureENHasTwoSidesWithStructure(TradeCaptureReport msg, TradeCaptureReport inboundRequest) {
		String eventSource = null;
		try { eventSource = msg.getField(new StringField(1011)).getValue(); } catch (Exception e) { return; }
		if (eventSource == null || eventSource.length() < 2) return;
		String suffix = eventSource.substring(eventSource.length() - 2);
		if (!"EN".equals(suffix) && !"CR".equals(suffix)) return;
		try {
			GatewayAllocQtyEcho.InboundSidePricing pricing = GatewayAllocQtyEcho.extractInboundSidePricing(inboundRequest);
			quickfix.fix44.TradeCaptureReport.NoSides firstSide = buildFirstSideForEN(
					pricing.commission, pricing.commType, pricing.allocQty, pricing.allocAccount);
			quickfix.fix44.TradeCaptureReport.NoSides secondSide = buildSecondSideForEN();
			clearAllNoSides(msg);
			msg.addGroup(firstSide);
			msg.addGroup(secondSide);
			msg.setField(new NoSides(2));
			log.debug("ensureENHasTwoSidesWithStructure: set exactly two sides for EN.");
		} catch (Exception e) { log.trace("ensureENHasTwoSidesWithStructure: {}", e.getMessage()); }
	}

	/** For CACX/SPCX/TSCX: ensure 552=1 with exactly one side matching valid format: 54=2, 37=NONE, 453=1, 448=JPMS, 447=C, 452=1 (no 802/523/803/528/58). */
	private void ensureCXHasOneSideWithStructure(TradeCaptureReport msg) {
		String eventSource = null;
		try { eventSource = msg.getField(new StringField(1011)).getValue(); } catch (Exception e) { return; }
		if (eventSource == null || !eventSource.endsWith("CX")) return;
		try {
			quickfix.fix44.TradeCaptureReport.NoSides cxSide = buildSidesGroup('2', "JPMS", 1); // 54=2, 37=NONE, 448=JPMS, 447=C, 452=1
			clearAllNoSides(msg);
			msg.addGroup(cxSide);
			log.debug("ensureCXHasOneSideWithStructure: set exactly one side for CX (552=1).");
		} catch (Exception e) { log.trace("ensureCXHasOneSideWithStructure: {}", e.getMessage()); }
	}
	
	public void onMessage(Message msg, SessionID sessionID) {
		try { 
			log.info(msg.toString());  
		} catch (Exception e) { 
		  e.printStackTrace(); 
		}		 
	}
	
	/*
	 * int logOnCount=0; public void onMessage(Logon msg, SessionID sessionID) { try {
	 * 
	 * Thread.sleep(20000); } catch (Exception e) { e.printStackTrace(); } }
	 */
	
	public void onMessage(TestRequest msg, SessionID sessionID) {
		try {
			if (msg.getHeader().getField(new SenderCompID()).getValue().equalsIgnoreCase(sessionID.getSenderCompID())) {
				log.info("Sending TestRequest message to Gateway :: SeqNumber [" + msg.getHeader().getField(new MsgSeqNum()) + "] :: " + msg.toString());
			
			}else {
				log.info("Received TestRequest message from gateway");
				log.info(msg.toString());				
			}
		} catch (FieldNotFound e) {
			// TODO Auto-generated catch block
			e.printStackTrace();
		}
		log.info(msg.toString());
	}
	
	public void onMessage(Heartbeat msg, SessionID sessionID) throws FieldNotFound {

		try {
			String senderCompID = msg.getHeader().getField(new SenderCompID()).getValue(); 
			log.info("");
			
			if ( senderCompID.equalsIgnoreCase(sessionID.getSenderCompID())) {
				heartbeatcount++;
				if (heartBeatRequiredEffective(sessionID)) {
					boolean hbDelay = heartBtDelayEffective(sessionID);
					int hbDelayCount = heartBtDelayCountEffective(sessionID);
					int hbDelayTime = heartBtDelayTimeEffective(sessionID);
					log.info("HeartBtDelay :: {} \t HeartBtDelayCount :: {} Current HeartBtCount :: {}",
						hbDelay, hbDelayCount, heartbeatcount);
					if (hbDelay && heartbeatcount == hbDelayCount) {
						log.info("Heart Beat Delay Time is [{}]", hbDelayTime);
						Thread.sleep(hbDelayTime * 1000L);
						log.info("Heartbeat message from FINRA-{} to Gateway is :: {}", simulatorRoleFromConfig.toUpperCase(), msg.toString());
						heartbeatcount = 0;
					}
				}
				log.info("Sending Heartbeat message from FINRA-{} to Gateway :: SeqNumber [{}] {}", simulatorRoleFromConfig.toUpperCase(), msg.getHeader().getField(new MsgSeqNum()), msg.toString());
			} else {
				log.info("Received Heartbeat message from gateway");
				log.info(msg.toString());
			}
		
		} catch (Exception e) {
			
			e.printStackTrace();
		}

	}
	
	
	private String getTrdRptID() {
		return Long.valueOf(System.nanoTime() + (nextID++)).toString();
	}

	/** Unique OrderID for NoSides group (37); JPMS requires 37 in each side. */
	private String getOrderID() {
		return "ORD" + (System.nanoTime() + (nextID++));
	}

	private String getControlDate() {
		ControlNumberAllocator alloc = controlNumberAllocator;
		if (alloc != null) {
			return alloc.todayControlDate();
		}
		SimpleDateFormat f = new SimpleDateFormat("yyyyMMdd");
		return f.format(new Date());
	}

	/*private String getFinraControlNo() {
		return Long.valueOf(System.currentTimeMillis() + (nextID++)).toString().substring(0, 9);
	}*/
	
	/**
	 * FINRA TradeID / control number (tag 1003). Unique per control date (and product prefix 1=SP, 2=CA, 7=TS).
	 * Persisted via {@link ControlNumberAllocator} when JDBC is available so restarts do not reuse numbers.
	 */
	private String getFinraControlNo(String secType) {
		String s = secType != null ? secType.trim().toUpperCase() : "";
		String prefix;
		if (s.startsWith("TS")) {
			prefix = "7";
		} else if (s.startsWith("CA")) {
			prefix = "2";
		} else if (s.startsWith("SP")) {
			prefix = "1";
		} else {
			prefix = "1";
		}
		ControlNumberAllocator alloc = controlNumberAllocator;
		if (alloc != null) {
			return alloc.allocate(getControlDate(), prefix);
		}
		// No allocator wired (should not happen in normal Simulator startup): keep advancing nextID but this is not day-unique across restarts.
		return prefix + String.format("%09d", Math.floorMod(nextID++, 1_000_000_000));
	}
		 
	private static class TradeRptStatus extends IntField {
		static final long serialVersionUID = 20050620;

		public static final int FIELD = 939;
		public static final int REJECTED = 1;

		public TradeRptStatus() {
			super(FIELD);
		}

		public TradeRptStatus(int data) {
			super(939, data);
		}
	}

}

class FinraSecurityIDSource extends SecurityIDSource {
	static final long serialVersionUID = 20050618;

	public static final int FIELD = 22;
	public static final String SYMBOL = "8";

	public FinraSecurityIDSource() {
		super();
	}

	public FinraSecurityIDSource(String data) {
		super(data);
	}
}
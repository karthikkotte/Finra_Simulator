package com.wizcom.fix.simulator;

import java.math.BigDecimal;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.atomic.AtomicLong;

import quickfix.FieldNotFound;
import quickfix.SessionID;
import quickfix.StringField;
import quickfix.fix44.TradeCaptureReport;

/**
 * Open dealer reports for the secondary simulator (JPMS gateway and JPMB gateway).
 * <p>
 * Matching is opposite-side, same security (CUSIP)/price/trade date/settl/MPID pair.
 * Quantity may differ: one large report can fill against many smaller opposite reports
 * (One-to-Many, e.g. JPMS 10000 vs JPMB 5000+5000) and many smaller reports can fill
 * one large opposite (Many-to-One, e.g. JPMS 5000+5000 vs JPMB 10000), using residual
 * quantity until each side is fully consumed. Use a unique CUSIP per scenario so open
 * leftovers from other tests do not share the economics bucket.
 */
public final class TwoPartyMatchBook {

	private static final int PARTY_ROLE_EXECUTING = 1;
	private static final int PARTY_ROLE_CONTRA = 17;

	/** Bucketed by economics without qty (qty is residual-matched). */
	private final ConcurrentMap<String, Deque<OpenTrade>> openByEconomics = new ConcurrentHashMap<String, Deque<OpenTrade>>();
	private final ConcurrentMap<String, OpenTrade> openByAlias = new ConcurrentHashMap<String, OpenTrade>();
	private final ConcurrentMap<String, OpenTrade> matchedByAlias = new ConcurrentHashMap<String, OpenTrade>();
	private final AtomicLong matchSeq = new AtomicLong(1);

	/** One fill slice between two open/matched trades. */
	public static final class MatchFill {
		public final OpenTrade left;
		public final OpenTrade right;
		public final BigDecimal fillQty;
		public final String matchId;

		MatchFill(OpenTrade left, OpenTrade right, BigDecimal fillQty, String matchId) {
			this.left = left;
			this.right = right;
			this.fillQty = fillQty;
			this.matchId = matchId;
		}
	}

	/** Result of consuming residual qty from one opposite open trade. */
	public static final class ContraTake {
		public final OpenTrade other;
		public final BigDecimal fillQty;

		ContraTake(OpenTrade other, BigDecimal fillQty) {
			this.other = other;
			this.fillQty = fillQty;
		}
	}

	public static final class OpenTrade {
		public final SessionID sessionID;
		public final String product;
		public final String executingMpid;
		public final String contraMpid;
		public final char executingSide;
		public final String security;
		/** Original reported qty (tag 32), normalized. */
		public final String qty;
		public final String price;
		public final String tradeDate;
		public final String settlDate;
		/** Economics without quantity — residual matching shares this bucket. */
		public final String economicsKey;
		public final String tradeId;
		public final String controlDate;
		public final String clientTradeReportId;
		public final TradeCaptureReport inbound;
		final List<String> aliases;
		public final BigDecimal originalQty;
		/** Remaining unmatched quantity; zero when fully matched. */
		public volatile BigDecimal remainingQty;
		public volatile boolean matched;
		/** Last fill counterparty (1:1 compatibility). */
		public volatile OpenTrade counterparty;
		/** All fill counterparties (1:N / N:1). */
		public final List<OpenTrade> counterparties = Collections.synchronizedList(new ArrayList<OpenTrade>());
		/** All fills involving this trade. */
		public final List<MatchFill> fills = Collections.synchronizedList(new ArrayList<MatchFill>());
		public volatile String matchTradeId;
		/** FINRA TradeReportID (571) on the entry acknowledgement. */
		public volatile String finraTradeReportId;
		/** TradeReportID of the allege sent to the contra gateway. */
		public volatile String allegeToContraReportId;
		/** Logged-on session for the contra MPID, when one is configured. */
		public volatile SessionID contraSessionID;

		OpenTrade(SessionID sessionID, String product, String executingMpid, String contraMpid, char executingSide,
				String security, String qty, String price, String tradeDate, String settlDate, String economicsKey,
				String tradeId, String controlDate, String clientTradeReportId, TradeCaptureReport inbound,
				List<String> aliases, BigDecimal originalQty) {
			this.sessionID = sessionID;
			this.product = product;
			this.executingMpid = executingMpid;
			this.contraMpid = contraMpid;
			this.executingSide = executingSide;
			this.security = security;
			this.qty = qty;
			this.price = price;
			this.tradeDate = tradeDate;
			this.settlDate = settlDate;
			this.economicsKey = economicsKey;
			this.tradeId = tradeId;
			this.controlDate = controlDate;
			this.clientTradeReportId = clientTradeReportId;
			this.inbound = inbound;
			this.aliases = aliases;
			this.originalQty = originalQty;
			this.remainingQty = originalQty;
		}

		public boolean hasRemaining() {
			return remainingQty != null && remainingQty.signum() > 0;
		}
	}

	/**
	 * @param finraTradeId control number assigned on the acknowledgement (tag 1003)
	 * @param controlDate control date assigned on the acknowledgement (tag 22011)
	 */
	public OpenTrade create(TradeCaptureReport inbound, SessionID sessionID, String product, String finraTradeId,
			String controlDate) {
		if (inbound == null || sessionID == null) {
			return null;
		}
		String exec = null;
		String contra = null;
		char execSide = 0;
		try {
			int n = inbound.getNoSides().getValue();
			for (int i = 1; i <= n; i++) {
				TradeCaptureReport.NoSides side = new TradeCaptureReport.NoSides();
				inbound.getGroup(i, side);
				char sideVal = 0;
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
				for (int p = 1; p <= parties; p++) {
					TradeCaptureReport.NoSides.NoPartyIDs party = new TradeCaptureReport.NoSides.NoPartyIDs();
					side.getGroup(p, party);
					try {
						int role = party.getPartyRole().getValue();
						String mpid = party.getPartyID().getValue();
						if (mpid == null || mpid.trim().isEmpty()) {
							continue;
						}
						if (role == PARTY_ROLE_CONTRA) {
							contra = mpid.trim().toUpperCase();
						} else if (role == PARTY_ROLE_EXECUTING) {
							exec = mpid.trim().toUpperCase();
							execSide = sideVal;
						}
					} catch (FieldNotFound ignored) {
					}
				}
			}
		} catch (FieldNotFound ignored) {
			return null;
		}
		if (exec == null && sessionID.getTargetCompID() != null) {
			exec = sessionID.getTargetCompID().trim().toUpperCase();
		}
		if (exec == null || contra == null || exec.equals(contra) || execSide == 0) {
			return null;
		}
		String security = stringTag(inbound, 48);
		String qty = decimalTag(inbound, 32);
		String px = decimalTag(inbound, 31);
		String tradeDate = stringTag(inbound, 75);
		if (security == null || qty == null || px == null || tradeDate == null) {
			return null;
		}
		BigDecimal originalQty;
		try {
			originalQty = new BigDecimal(qty);
		} catch (NumberFormatException e) {
			return null;
		}
		if (originalQty.signum() <= 0) {
			return null;
		}
		String settl = stringTag(inbound, 64);
		if (settl == null) {
			settl = "";
		}
		String securityKey = security.toUpperCase();
		// Qty intentionally excluded so 1:N / N:1 residual matching shares one bucket.
		String economics = product + "|" + securityKey + "|" + px + "|" + tradeDate + "|" + settl
				+ "|" + pairKey(exec, contra);
		String clientId = stringTag(inbound, 571);
		List<String> aliases = new ArrayList<String>();
		addAlias(aliases, finraTradeId);
		addAlias(aliases, clientId);
		addAlias(aliases, stringTag(inbound, 572));
		addAlias(aliases, stringTag(inbound, 1126));
		return new OpenTrade(sessionID, product, exec, contra, execSide, securityKey, qty, px, tradeDate, settl,
				economics, blankToNull(finraTradeId), blankToNull(controlDate), blankToNull(clientId), inbound, aliases,
				originalQty);
	}

	public synchronized OpenTrade findReferenced(TradeCaptureReport inbound) {
		if (inbound == null) {
			return null;
		}
		String[] ids = new String[] { stringTag(inbound, 1003), stringTag(inbound, 572), stringTag(inbound, 571),
				stringTag(inbound, 1126) };
		for (int i = 0; i < ids.length; i++) {
			OpenTrade matched = alias(matchedByAlias, ids[i]);
			if (matched != null) {
				return matched;
			}
		}
		for (int i = 0; i < ids.length; i++) {
			OpenTrade open = alias(openByAlias, ids[i]);
			if (open != null) {
				return open;
			}
		}
		return null;
	}

	public synchronized void park(OpenTrade trade) {
		if (trade == null) {
			return;
		}
		removeFromOpenBucket(trade);
		unindex(openByAlias, trade);
		unindex(matchedByAlias, trade);
		trade.matched = !trade.hasRemaining() && !trade.fills.isEmpty();
		if (trade.hasRemaining()) {
			trade.matched = false;
			bucket(trade.economicsKey).addLast(trade);
			index(openByAlias, trade);
		} else if (!trade.fills.isEmpty()) {
			trade.matched = true;
			index(matchedByAlias, trade);
		}
	}

	/**
	 * Consumes the oldest opposite-side residual that can fill against {@code mine}.
	 * Reduces {@code remainingQty} on both sides by the fill size. Exact 1:1 is the
	 * special case where fill equals both remaining quantities.
	 */
	public synchronized ContraTake takeContra(OpenTrade mine) {
		if (mine == null || !mine.hasRemaining()) {
			return null;
		}
		Deque<OpenTrade> deque = openByEconomics.get(mine.economicsKey);
		if (deque == null || deque.isEmpty()) {
			return null;
		}
		for (OpenTrade other : deque) {
			if (other == mine || !other.hasRemaining()) {
				continue;
			}
			if (!isOpposite(mine, other)) {
				continue;
			}
			BigDecimal fill = mine.remainingQty.min(other.remainingQty);
			if (fill.signum() <= 0) {
				continue;
			}
			mine.remainingQty = mine.remainingQty.subtract(fill);
			other.remainingQty = other.remainingQty.subtract(fill);
			if (!other.hasRemaining()) {
				deque.remove(other);
				unindex(openByAlias, other);
				if (deque.isEmpty()) {
					openByEconomics.remove(mine.economicsKey, deque);
				}
			}
			return new ContraTake(other, fill);
		}
		return null;
	}

	/**
	 * Explains why {@link #takeContra(OpenTrade)} found nothing: no open contra for this MPID pair,
	 * or the closest open trade(s) with field-level diffs (price, security, etc.).
	 * Qty-only differences are residual-match candidates and are described as waiting for fill capacity.
	 */
	public synchronized String explainUnmatched(OpenTrade mine) {
		if (mine == null) {
			return "trade is null";
		}
		List<OpenTrade> candidates = new ArrayList<OpenTrade>();
		for (Deque<OpenTrade> deque : openByEconomics.values()) {
			if (deque == null) {
				continue;
			}
			for (OpenTrade other : deque) {
				if (other == mine || !other.hasRemaining()) {
					continue;
				}
				if (!sameProduct(mine, other)) {
					continue;
				}
				if (mine.executingMpid.equals(other.contraMpid) && mine.contraMpid.equals(other.executingMpid)) {
					candidates.add(other);
				}
			}
		}
		if (candidates.isEmpty()) {
			return "no open contra for MPID pair " + mine.executingMpid + "/" + mine.contraMpid
					+ " (product " + mine.product + ")";
		}
		StringBuilder out = new StringBuilder();
		int limit = Math.min(candidates.size(), 3);
		for (int i = 0; i < limit; i++) {
			OpenTrade other = candidates.get(i);
			if (i > 0) {
				out.append(" | ");
			}
			out.append("vs trade ").append(other.tradeId != null ? other.tradeId : "?");
			out.append(" (").append(other.executingMpid).append(' ').append(other.executingSide).append("): ");
			if (isOpposite(mine, other) && sameNonQtyEconomics(mine, other)) {
				out.append("residual open (mineRemaining=").append(mine.remainingQty)
						.append(" otherRemaining=").append(other.remainingQty).append(")");
			} else {
				out.append(diffFields(mine, other));
			}
		}
		if (candidates.size() > limit) {
			out.append(" | ...and ").append(candidates.size() - limit).append(" more open contra(s)");
		}
		return out.toString();
	}

	private static boolean sameProduct(OpenTrade a, OpenTrade b) {
		if (a.product == null || b.product == null) {
			return a.product == b.product;
		}
		return a.product.equalsIgnoreCase(b.product);
	}

	private static boolean isOpposite(OpenTrade mine, OpenTrade other) {
		return mine.executingMpid.equals(other.contraMpid) && mine.contraMpid.equals(other.executingMpid)
				&& mine.executingSide != other.executingSide;
	}

	private static boolean sameNonQtyEconomics(OpenTrade mine, OpenTrade other) {
		return eq(mine.security, other.security) && eq(mine.price, other.price) && eq(mine.tradeDate, other.tradeDate)
				&& eq(blankToEmpty(mine.settlDate), blankToEmpty(other.settlDate)) && sameProduct(mine, other);
	}

	private static boolean eq(String a, String b) {
		String x = a != null ? a : "";
		String y = b != null ? b : "";
		return x.equals(y);
	}

	private static String diffFields(OpenTrade mine, OpenTrade other) {
		List<String> diffs = new ArrayList<String>();
		addDiff(diffs, "security", mine.security, other.security);
		addDiff(diffs, "price", mine.price, other.price);
		addDiff(diffs, "tradeDate", mine.tradeDate, other.tradeDate);
		addDiff(diffs, "settlDate", blankToEmpty(mine.settlDate), blankToEmpty(other.settlDate));
		if (!eq(mine.qty, other.qty)) {
			diffs.add("qty differed (mine=" + mine.qty + " other=" + other.qty
					+ "; residual matching applies when other fields match)");
		}
		if (mine.executingSide == other.executingSide) {
			diffs.add("side same (both " + mine.executingSide + "; need opposite)");
		}
		if (diffs.isEmpty()) {
			return "economics match but not taken (check side/MPID swap)";
		}
		StringBuilder sb = new StringBuilder();
		for (int i = 0; i < diffs.size(); i++) {
			if (i > 0) {
				sb.append("; ");
			}
			sb.append(diffs.get(i));
		}
		return sb.toString();
	}

	private static void addDiff(List<String> diffs, String label, String mine, String other) {
		String a = mine != null ? mine : "";
		String b = other != null ? other : "";
		if (!a.equals(b)) {
			diffs.add(label + " differed (mine=" + a + " other=" + b + ")");
		}
	}

	private static String blankToEmpty(String v) {
		return v == null ? "" : v;
	}

	/**
	 * Records a pair as matched. If remainings were already reduced by {@link #takeContra},
	 * only the fill link is recorded; otherwise remaining qty is consumed here (exact 1:1 helper).
	 */
	public synchronized void rememberPair(OpenTrade left, OpenTrade right, String matchId) {
		if (left == null || right == null) {
			return;
		}
		BigDecimal fill = left.remainingQty.min(right.remainingQty);
		if (fill.signum() <= 0) {
			// Already consumed by takeContra — recover fill from how much left the originals.
			BigDecimal consumedLeft = left.originalQty.subtract(left.remainingQty);
			BigDecimal consumedRight = right.originalQty.subtract(right.remainingQty);
			fill = consumedLeft.min(consumedRight);
			if (fill.signum() <= 0) {
				fill = consumedLeft.max(consumedRight);
			}
			if (fill.signum() <= 0) {
				fill = left.originalQty.min(right.originalQty);
			}
		} else {
			left.remainingQty = left.remainingQty.subtract(fill);
			right.remainingQty = right.remainingQty.subtract(fill);
		}
		rememberFill(left, right, matchId, fill);
	}

	/**
	 * Records one residual fill. Fully consumed sides move to the matched index;
	 * sides with remaining quantity stay open for further 1:N / N:1 fills.
	 */
	public synchronized void rememberFill(OpenTrade left, OpenTrade right, String matchId, BigDecimal fillQty) {
		if (left == null || right == null) {
			return;
		}
		BigDecimal fill = fillQty != null ? fillQty : BigDecimal.ZERO;
		MatchFill link = new MatchFill(left, right, fill, matchId);
		left.fills.add(link);
		right.fills.add(link);
		if (!left.counterparties.contains(right)) {
			left.counterparties.add(right);
		}
		if (!right.counterparties.contains(left)) {
			right.counterparties.add(left);
		}
		left.counterparty = right;
		right.counterparty = left;
		left.matchTradeId = matchId;
		right.matchTradeId = matchId;

		finalizeSideAfterFill(left);
		finalizeSideAfterFill(right);
	}

	private void finalizeSideAfterFill(OpenTrade trade) {
		removeFromOpenBucket(trade);
		unindex(openByAlias, trade);
		unindex(matchedByAlias, trade);
		if (trade.hasRemaining()) {
			trade.matched = false;
			bucket(trade.economicsKey).addLast(trade);
			index(openByAlias, trade);
		} else {
			trade.matched = true;
			index(matchedByAlias, trade);
		}
	}

	/** Drops this report from the open and matched books. Does not touch counterparties. */
	public synchronized void forget(OpenTrade trade) {
		if (trade == null) {
			return;
		}
		removeFromOpenBucket(trade);
		unindex(openByAlias, trade);
		unindex(matchedByAlias, trade);
		trade.matched = false;
		trade.counterparty = null;
	}

	/**
	 * Restores quantity previously filled against {@code other} onto {@code trade} (used when a
	 * cancel/unmatch releases one leg of a multi-fill).
	 */
	public synchronized void restoreFillQty(OpenTrade trade, OpenTrade other) {
		if (trade == null || other == null) {
			return;
		}
		BigDecimal restore = BigDecimal.ZERO;
		List<MatchFill> copy = new ArrayList<MatchFill>(trade.fills);
		for (MatchFill f : copy) {
			if ((f.left == trade && f.right == other) || (f.right == trade && f.left == other)) {
				restore = restore.add(f.fillQty);
				trade.fills.remove(f);
				other.fills.remove(f);
			}
		}
		trade.counterparties.remove(other);
		other.counterparties.remove(trade);
		if (trade.counterparty == other) {
			trade.counterparty = trade.counterparties.isEmpty() ? null : trade.counterparties.get(trade.counterparties.size() - 1);
		}
		if (other.counterparty == trade) {
			other.counterparty = other.counterparties.isEmpty() ? null : other.counterparties.get(other.counterparties.size() - 1);
		}
		if (restore.signum() > 0) {
			trade.remainingQty = trade.remainingQty.add(restore);
			if (trade.remainingQty.compareTo(trade.originalQty) > 0) {
				trade.remainingQty = trade.originalQty;
			}
		}
	}

	public String allocateMatchId(String product, boolean matched) {
		long n = matchSeq.getAndIncrement() % 10_000_000L;
		if (n <= 0) {
			n = 1;
		}
		String p = product == null ? "" : product;
		if ("CA".equalsIgnoreCase(p)) {
			return matched ? String.format("2%09d", n) : String.format("221%07d", n);
		}
		if ("TS".equalsIgnoreCase(p)) {
			return matched ? String.format("7%09d", n) : String.format("721%07d", n);
		}
		return matched ? String.format("1%09d", n) : String.format("121%07d", n);
	}

	private void removeFromOpenBucket(OpenTrade trade) {
		Deque<OpenTrade> deque = openByEconomics.get(trade.economicsKey);
		if (deque != null) {
			deque.remove(trade);
			if (deque.isEmpty()) {
				openByEconomics.remove(trade.economicsKey, deque);
			}
		}
	}

	private Deque<OpenTrade> bucket(String key) {
		Deque<OpenTrade> existing = openByEconomics.get(key);
		if (existing != null) {
			return existing;
		}
		Deque<OpenTrade> created = new ArrayDeque<OpenTrade>();
		Deque<OpenTrade> raced = openByEconomics.putIfAbsent(key, created);
		return raced != null ? raced : created;
	}

	private static void index(ConcurrentMap<String, OpenTrade> map, OpenTrade trade) {
		for (int i = 0; i < trade.aliases.size(); i++) {
			map.put(trade.aliases.get(i), trade);
		}
	}

	private static void unindex(ConcurrentMap<String, OpenTrade> map, OpenTrade trade) {
		for (int i = 0; i < trade.aliases.size(); i++) {
			String alias = trade.aliases.get(i);
			OpenTrade current = map.get(alias);
			if (current == trade) {
				map.remove(alias, trade);
			}
		}
	}

	private static OpenTrade alias(ConcurrentMap<String, OpenTrade> map, String id) {
		if (id == null || id.isEmpty()) {
			return null;
		}
		return map.get(id);
	}

	private static void addAlias(List<String> aliases, String id) {
		String v = blankToNull(id);
		if (v != null && !aliases.contains(v)) {
			aliases.add(v);
		}
	}

	private static String pairKey(String a, String b) {
		if (a.compareTo(b) <= 0) {
			return a + "+" + b;
		}
		return b + "+" + a;
	}

	private static String blankToNull(String v) {
		if (v == null) {
			return null;
		}
		String t = v.trim();
		return t.isEmpty() ? null : t;
	}

	private static String stringTag(TradeCaptureReport msg, int tag) {
		try {
			if (!msg.isSetField(tag)) {
				return null;
			}
			String v = msg.getField(new StringField(tag)).getValue();
			return blankToNull(v);
		} catch (FieldNotFound e) {
			return null;
		}
	}

	private static String decimalTag(TradeCaptureReport msg, int tag) {
		String raw = stringTag(msg, tag);
		if (raw == null) {
			return null;
		}
		try {
			return new BigDecimal(raw).stripTrailingZeros().toPlainString();
		} catch (NumberFormatException e) {
			return raw;
		}
	}
}

package com.wizcom.fix.simulator;

import java.math.BigDecimal;

import junit.framework.TestCase;
import quickfix.SessionID;
import quickfix.field.LastPx;
import quickfix.field.LastQty;
import quickfix.field.PartyID;
import quickfix.field.PartyRole;
import quickfix.field.SecurityID;
import quickfix.field.SettlDate;
import quickfix.field.Side;
import quickfix.field.TradeDate;
import quickfix.field.TradeReportID;
import quickfix.fix44.TradeCaptureReport;

/**
 * JPMS (GW-1) contra JPMB, and JPMB (GW-2) contra JPMS — 1:1 plus residual 1:N / N:1.
 */
public class TwoPartyMatchBookTest extends TestCase {

	private final SessionID jpms = new SessionID("FIX.4.4", "FNRA", "SP", "JPMS", "677C");
	private final SessionID jpmb = new SessionID("FIX.4.4", "FNRA", "SP", "JPMB", "677E");

	public void testOppositeGatewaysMatchAndShareOneControlNumber() {
		TwoPartyMatchBook book = new TwoPartyMatchBook();
		TwoPartyMatchBook.OpenTrade sell = book.create(report("JPMS", '2', "JPMB", '1', "89.00", "6000"), jpms, "SP",
				"1000000081", "20260102");
		TwoPartyMatchBook.OpenTrade buy = book.create(report("JPMB", '1', "JPMS", '2', "89.0", "6000.00"), jpmb, "SP",
				"1000000082", "20260102");

		assertNotNull(sell);
		assertNotNull(buy);
		book.park(sell);
		TwoPartyMatchBook.ContraTake take = book.takeContra(buy);
		assertNotNull(take);
		assertSame(sell, take.other);
		assertEquals(0, new BigDecimal("6000").compareTo(take.fillQty));
		String matchId = book.allocateMatchId("SP", true);
		String otherId = book.allocateMatchId("SP", true);
		assertFalse(matchId.equals(otherId));
		assertTrue(matchId.startsWith("1"));
		assertEquals(10, matchId.length());
		book.rememberFill(buy, take.other, matchId, take.fillQty);
		assertSame(sell, book.findReferenced(reportRef("1000000081")));
		assertEquals(matchId, sell.matchTradeId);
		assertEquals(matchId, buy.matchTradeId);
		assertFalse(sell.hasRemaining());
		assertFalse(buy.hasRemaining());
	}

	public void testSameSideDoesNotMatch() {
		TwoPartyMatchBook book = new TwoPartyMatchBook();
		TwoPartyMatchBook.OpenTrade first = book.create(report("JPMS", '2', "JPMB", '1', "89", "100"), jpms, "SP",
				"1000000001", "20260102");
		TwoPartyMatchBook.OpenTrade second = book.create(report("JPMS", '2', "JPMB", '1', "89", "100"), jpms, "SP",
				"1000000002", "20260102");
		book.park(first);
		assertNull(book.takeContra(second));
	}

	public void testDifferentPriceDoesNotMatch() {
		TwoPartyMatchBook book = new TwoPartyMatchBook();
		TwoPartyMatchBook.OpenTrade sell = book.create(report("JPMS", '2', "JPMB", '1', "89", "100"), jpms, "SP",
				"1000000003", "20260102");
		TwoPartyMatchBook.OpenTrade buy = book.create(report("JPMB", '1', "JPMS", '2', "90", "100"), jpmb, "SP",
				"1000000004", "20260102");
		book.park(sell);
		assertNull(book.takeContra(buy));
		String why = book.explainUnmatched(buy);
		assertTrue(why, why.contains("price differed"));
		assertTrue(why, why.contains("mine=90"));
		assertTrue(why, why.contains("other=89"));
	}

	public void testExplainUnmatchedWhenNoContraOpen() {
		TwoPartyMatchBook book = new TwoPartyMatchBook();
		TwoPartyMatchBook.OpenTrade sell = book.create(report("JPMS", '2', "JPMB", '1', "89", "100"), jpms, "SP",
				"1000000005", "20260102");
		String why = book.explainUnmatched(sell);
		assertTrue(why, why.contains("no open contra"));
		assertTrue(why, why.contains("JPMS/JPMB"));
	}

	/** One-to-Many: large sell 10000 fills against two buys 5000+5000 (Testcase-1). */
	public void testOneToManyLargeSellFillsTwoSmallBuys() {
		TwoPartyMatchBook book = new TwoPartyMatchBook();
		TwoPartyMatchBook.OpenTrade sell = book.create(report("JPMS", '2', "JPMB", '1', "110", "10000"), jpms, "SP",
				"1000000101", "20260102");
		TwoPartyMatchBook.OpenTrade buy1 = book.create(report("JPMB", '1', "JPMS", '2', "110", "5000"), jpmb, "SP",
				"1000000102", "20260102");
		TwoPartyMatchBook.OpenTrade buy2 = book.create(report("JPMB", '1', "JPMS", '2', "110", "5000"), jpmb, "SP",
				"1000000103", "20260102");

		book.park(sell);

		TwoPartyMatchBook.ContraTake t1 = book.takeContra(buy1);
		assertNotNull(t1);
		assertSame(sell, t1.other);
		assertEquals(0, new BigDecimal("5000").compareTo(t1.fillQty));
		book.rememberFill(buy1, sell, book.allocateMatchId("SP", true), t1.fillQty);
		assertFalse(buy1.hasRemaining());
		assertTrue(buy1.matched);
		assertTrue(sell.hasRemaining());
		assertEquals(0, new BigDecimal("5000").compareTo(sell.remainingQty));
		assertFalse(sell.matched);

		book.park(sell); // residual still open
		TwoPartyMatchBook.ContraTake t2 = book.takeContra(buy2);
		assertNotNull(t2);
		assertSame(sell, t2.other);
		assertEquals(0, new BigDecimal("5000").compareTo(t2.fillQty));
		book.rememberFill(buy2, sell, book.allocateMatchId("SP", true), t2.fillQty);
		assertFalse(buy2.hasRemaining());
		assertFalse(sell.hasRemaining());
		assertTrue(sell.matched);
		assertEquals(2, sell.counterparties.size());
		assertTrue(sell.counterparties.contains(buy1));
		assertTrue(sell.counterparties.contains(buy2));
	}

	/** Many-to-One: two small sells 5000+5000 fill one large buy 10000. */
	public void testManyToOneTwoSmallSellsFillLargeBuy() {
		TwoPartyMatchBook book = new TwoPartyMatchBook();
		TwoPartyMatchBook.OpenTrade sell1 = book.create(report("JPMS", '2', "JPMB", '1', "110", "5000"), jpms, "SP",
				"1000000201", "20260102");
		TwoPartyMatchBook.OpenTrade sell2 = book.create(report("JPMS", '2', "JPMB", '1', "110", "5000"), jpms, "SP",
				"1000000202", "20260102");
		TwoPartyMatchBook.OpenTrade buy = book.create(report("JPMB", '1', "JPMS", '2', "110", "10000"), jpmb, "SP",
				"1000000203", "20260102");

		book.park(sell1);
		book.park(sell2);

		int fills = 0;
		while (buy.hasRemaining()) {
			TwoPartyMatchBook.ContraTake t = book.takeContra(buy);
			assertNotNull("expected fill " + (fills + 1), t);
			book.rememberFill(buy, t.other, book.allocateMatchId("SP", true), t.fillQty);
			fills++;
		}
		assertEquals(2, fills);
		assertTrue(buy.matched);
		assertFalse(sell1.hasRemaining());
		assertFalse(sell2.hasRemaining());
		assertEquals(2, buy.counterparties.size());
	}

	/**
	 * Many-to-One (Testcase style): two JPMS 5000 then one JPMB 10000, unique CUSIP.
	 * JPMB consumes both parked JPMS legs in one compare loop.
	 */
	public void testManyToOne_TwoJpms5000_ThenOneJpmb10000_UniqueCusip() {
		TwoPartyMatchBook book = new TwoPartyMatchBook();
		String cusip = "N21JPMS500A";
		TwoPartyMatchBook.OpenTrade jpms1 = book.create(
				report("JPMS", '2', "JPMB", '1', "110", "5000", cusip), jpms, "SP", "1000000401", "20260102");
		TwoPartyMatchBook.OpenTrade jpms2 = book.create(
				report("JPMS", '2', "JPMB", '1', "110", "5000", cusip), jpms, "SP", "1000000402", "20260102");
		TwoPartyMatchBook.OpenTrade large = book.create(
				report("JPMB", '1', "JPMS", '2', "110", "10000", cusip), jpmb, "SP", "1000000403", "20260102");

		book.park(jpms1);
		book.park(jpms2);

		int fills = 0;
		while (large.hasRemaining()) {
			TwoPartyMatchBook.ContraTake t = book.takeContra(large);
			assertNotNull("JPMB should fill against parked JPMS #" + (fills + 1), t);
			assertEquals(0, new BigDecimal("5000").compareTo(t.fillQty));
			assertTrue(t.other == jpms1 || t.other == jpms2);
			book.rememberFill(large, t.other, book.allocateMatchId("SP", true), t.fillQty);
			fills++;
		}
		assertEquals(2, fills);
		assertTrue(large.matched);
		assertFalse(jpms1.hasRemaining());
		assertFalse(jpms2.hasRemaining());
		assertTrue(jpms1.matched);
		assertTrue(jpms2.matched);
		assertEquals(2, large.counterparties.size());
	}

	/**
	 * Many-to-One reverse arrival: JPMB 10000 parks first; each JPMS 5000 takes residual.
	 * Unique CUSIP keeps the bucket isolated from other scenarios.
	 */
	public void testManyToOne_OneJpmb10000_ThenTwoJpms5000_UniqueCusip() {
		TwoPartyMatchBook book = new TwoPartyMatchBook();
		String cusip = "N21JPMB1000B";
		TwoPartyMatchBook.OpenTrade large = book.create(
				report("JPMB", '1', "JPMS", '2', "110", "10000", cusip), jpmb, "SP", "1000000410", "20260102");
		TwoPartyMatchBook.OpenTrade jpms1 = book.create(
				report("JPMS", '2', "JPMB", '1', "110", "5000", cusip), jpms, "SP", "1000000411", "20260102");
		TwoPartyMatchBook.OpenTrade jpms2 = book.create(
				report("JPMS", '2', "JPMB", '1', "110", "5000", cusip), jpms, "SP", "1000000412", "20260102");

		book.park(large);

		TwoPartyMatchBook.ContraTake t1 = book.takeContra(jpms1);
		assertNotNull(t1);
		assertSame(large, t1.other);
		assertEquals(0, new BigDecimal("5000").compareTo(t1.fillQty));
		book.rememberFill(jpms1, large, book.allocateMatchId("SP", true), t1.fillQty);
		assertFalse(jpms1.hasRemaining());
		assertTrue(large.hasRemaining());
		assertEquals(0, new BigDecimal("5000").compareTo(large.remainingQty));

		book.park(large);
		TwoPartyMatchBook.ContraTake t2 = book.takeContra(jpms2);
		assertNotNull(t2);
		assertSame(large, t2.other);
		book.rememberFill(jpms2, large, book.allocateMatchId("SP", true), t2.fillQty);
		assertFalse(jpms2.hasRemaining());
		assertFalse(large.hasRemaining());
		assertTrue(large.matched);
		assertEquals(2, large.counterparties.size());
	}

	/** Different CUSIP must not residual-match even when qty/price/MPID align. */
	public void testUniqueCusipKeepsBucketsSeparate() {
		TwoPartyMatchBook book = new TwoPartyMatchBook();
		TwoPartyMatchBook.OpenTrade sell = book.create(
				report("JPMS", '2', "JPMB", '1', "110", "5000", "CUSIPAAAA1"), jpms, "SP", "1000000421", "20260102");
		TwoPartyMatchBook.OpenTrade buy = book.create(
				report("JPMB", '1', "JPMS", '2', "110", "5000", "CUSIPBBBB2"), jpmb, "SP", "1000000422", "20260102");
		book.park(sell);
		assertNull(book.takeContra(buy));
		String why = book.explainUnmatched(buy);
		assertTrue(why, why.contains("security differed") || why.contains("no open contra"));
	}

	/** Qty differs but price matches: partial residual fill (not a hard miss). */
	public void testQtyDiffPartialFillThenResidualOpen() {
		TwoPartyMatchBook book = new TwoPartyMatchBook();
		TwoPartyMatchBook.OpenTrade sell = book.create(report("JPMS", '2', "JPMB", '1', "89", "100"), jpms, "SP",
				"1000000006", "20260102");
		TwoPartyMatchBook.OpenTrade buy = book.create(report("JPMB", '1', "JPMS", '2', "89", "200"), jpmb, "SP",
				"1000000007", "20260102");
		book.park(sell);
		TwoPartyMatchBook.ContraTake take = book.takeContra(buy);
		assertNotNull(take);
		assertEquals(0, new BigDecimal("100").compareTo(take.fillQty));
		book.rememberFill(buy, take.other, book.allocateMatchId("SP", true), take.fillQty);
		assertFalse(sell.hasRemaining());
		assertTrue(buy.hasRemaining());
		assertEquals(0, new BigDecimal("100").compareTo(buy.remainingQty));
		book.park(buy);
		String why = book.explainUnmatched(buy);
		assertTrue(why, why.contains("residual open") || why.contains("no open contra"));
	}

	public void testUnmatchedControlNumberUsesProductPrefix() {
		TwoPartyMatchBook book = new TwoPartyMatchBook();
		assertTrue(book.allocateMatchId("CA", false).startsWith("221"));
		assertTrue(book.allocateMatchId("TS", false).startsWith("721"));
		assertTrue(book.allocateMatchId("SP", false).startsWith("121"));
		assertEquals(10, book.allocateMatchId("CA", true).length());
	}

	public void testCancelLookupFindsMatchedTradeByOriginalTradeId() {
		TwoPartyMatchBook book = new TwoPartyMatchBook();
		TwoPartyMatchBook.OpenTrade sell = book.create(report("JPMS", '2', "JPMB", '1', "89", "100"), jpms, "SP",
				"1000000081", "20260102");
		TwoPartyMatchBook.OpenTrade buy = book.create(report("JPMB", '1', "JPMS", '2', "89", "100"), jpmb, "SP",
				"1000000082", "20260102");
		book.rememberPair(sell, buy, "1000000107");
		TwoPartyMatchBook.OpenTrade found = book.findReferenced(reportRef("1000000081"));
		assertSame(sell, found);
		assertSame(buy, found.counterparty);
		book.forget(sell);
		book.forget(buy);
		buy.remainingQty = buy.originalQty;
		book.park(buy);
		assertNull(book.findReferenced(reportRef("1000000081")));
		assertSame(buy, book.findReferenced(reportRef("1000000082")));
	}

	public void testRestoreFillQtyReopensLargeAfterSmallCancel() {
		TwoPartyMatchBook book = new TwoPartyMatchBook();
		TwoPartyMatchBook.OpenTrade sell = book.create(report("JPMS", '2', "JPMB", '1', "110", "10000"), jpms, "SP",
				"1000000301", "20260102");
		TwoPartyMatchBook.OpenTrade buy1 = book.create(report("JPMB", '1', "JPMS", '2', "110", "5000"), jpmb, "SP",
				"1000000302", "20260102");
		book.park(sell);
		TwoPartyMatchBook.ContraTake t = book.takeContra(buy1);
		book.rememberFill(buy1, sell, "1000000999", t.fillQty);
		assertEquals(0, new BigDecimal("5000").compareTo(sell.remainingQty));

		book.restoreFillQty(sell, buy1);
		assertEquals(0, new BigDecimal("10000").compareTo(sell.remainingQty));
		assertTrue(buy1.fills.isEmpty());
	}

	private static TradeCaptureReport report(String exec, char execSide, String contra, char contraSide, String px,
			String qty) {
		return report(exec, execSide, contra, contraSide, px, qty, "01F0504A1");
	}

	private static TradeCaptureReport report(String exec, char execSide, String contra, char contraSide, String px,
			String qty, String securityId) {
		TradeCaptureReport msg = new TradeCaptureReport();
		msg.set(new TradeReportID("CLIENT-1"));
		msg.set(new SecurityID(securityId));
		msg.set(new LastQty(Double.parseDouble(qty)));
		msg.set(new LastPx(Double.parseDouble(px)));
		msg.set(new TradeDate("20260102"));
		msg.set(new SettlDate("20260103"));
		msg.addGroup(side(execSide, exec, 1));
		msg.addGroup(side(contraSide, contra, 17));
		return msg;
	}

	private static TradeCaptureReport reportRef(String tradeId) {
		TradeCaptureReport msg = new TradeCaptureReport();
		msg.setString(1003, tradeId);
		return msg;
	}

	private static TradeCaptureReport.NoSides side(char sideVal, String mpid, int role) {
		TradeCaptureReport.NoSides group = new TradeCaptureReport.NoSides();
		group.set(new Side(sideVal));
		TradeCaptureReport.NoSides.NoPartyIDs party = new TradeCaptureReport.NoSides.NoPartyIDs();
		party.set(new PartyID(mpid));
		party.set(new PartyRole(role));
		group.addGroup(party);
		return group;
	}
}

"""Build the plain-English system guide PDF (`python -m scripts.build_system_pdf`).

Writes `reports/Sentinel - How It Works.pdf`. Text only, no secrets read.
"""
from __future__ import annotations

from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.pagesizes import LETTER
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import inch
from reportlab.platypus import (
    ListFlowable, ListItem, PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle,
)

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "reports" / "Sentinel - How It Works.pdf"

SECTIONS = [
    ("1. What Sentinel is", [
        "Sentinel watches the world and the markets at the same time, and tells you when things in "
        "different places are connected. It reads ships, planes, satellites, news, social posts, "
        "government filings, stock and options prices, crypto, and prediction markets, and looks for "
        "moments when several of them point the same way.",
        "It is a research and early-warning tool. It never trades real money. A separate paper-only "
        "trader runs a simple stock model on a practice account, and no AI agent can influence it.",
        "Honesty first: nothing in Sentinel has yet been proven to beat the market. Every number it "
        "shows comes with its limits, and every new idea must pass a test written down in advance.",
    ]),
    ("2. The big picture: five layers", [
        "<b>Collect</b> - 13 collectors pull free data: stock quotes and options, SEC filings, macro "
        "releases, crypto, Polymarket and Kalshi, ship positions (AIS) and satellite radar (SAR), "
        "aircraft (ADS-B), earthquakes and fires, news, social channels, and public surveillance records.",
        "<b>Clean</b> - the enrichment service turns every raw item into one standard event, scores how "
        "unusual it is, tags where it happened, checks sanctions lists, and spots ships going dark.",
        "<b>Connect</b> - the correlation service matches events against rules, finds look-alike stories, "
        "detects cascades in hot spots, and runs statistics (correlation, lead-lag, contagion).",
        "<b>Reason</b> - the reasoning service writes multi-hypothesis scenarios for the strongest "
        "connections and later checks whether they came true. The agent swarm adds second opinions.",
        "<b>Show</b> - an API and a web dashboard (Desk, Book, Radar, Audit) present everything, with "
        "alerts sent out by Telegram or webhook.",
    ]),
    ("3. How a piece of data travels (example)", [
        "A tanker switches off its transponder near the Strait of Hormuz. The ship collector sees the gap; "
        "enrichment tags it 'dark vessel, Hormuz, exposes crude oil'. Minutes later military aircraft "
        "orbit nearby, GPS-quality readings drop, and a news wire reports an incident.",
        "The correlation layer sees four kinds of source agreeing in one place and raises an alert. "
        "The Situation Room checks for innocent explanations first - for example, a solar storm can fake "
        "GPS jamming, so if NOAA reports one, the alarm is marked 'debunked'.",
        "If it stands, Sentinel runs the shock forward: oil and tankers up first, airlines and cruise lines "
        "hurt next, defense and inflation hedges after. The scenario writer receives all of this, plus each "
        "exposed stock's conviction score and warnings, and produces three competing explanations with "
        "things to watch that would prove each one right or wrong.",
    ]),
    ("4. What it can tell you today", [
        "<b>Situation Room</b> - one-screen threat posture (Calm / Guarded / Elevated / Critical), active "
        "crises, false alarms it ruled out, agents that disagree, the closest historical precedent, and "
        "suggested actions. It also says how fresh its sensors are and lowers its confidence when some "
        "are stale or missing.",
        "<b>Stock card</b> - for any ticker: an overall conviction score with veto warnings; a first-, "
        "second- and third-order cause-and-effect chain; an early-warning score; whether insiders, big "
        "funds, options traders and short sellers agree or are fighting; four named patterns (quiet "
        "accumulation, positioning before an event, crowded and fragile, policy tailwind); a lopsided "
        "expected-move range; and how fast lawsuits and regulators are piling up.",
        "<b>Portfolio radar</b> - give it your watchlist and it finds hidden shared exposure to one crisis, "
        "the share of your list carrying warnings, natural hedges, and sorts names into opportunities, "
        "names to avoid, and high-volatility battlegrounds.",
        "<b>Shock simulator</b> - pick Hormuz, Taiwan Strait, Red Sea, Panama Canal, Black Sea, European "
        "gas, or NVDA and see who is hit and who benefits, hop by hop, with timing.",
        "<b>Mispricing radar</b> - spots when prediction-market odds have jumped but the related stock "
        "or its options have not caught up yet.",
    ]),
    ("5. The AI agents, and why they are on a leash", [
        "Sentinel runs a swarm of agents: a radar agent, a rule writer, a stock-correlation agent, a "
        "macro desk, a quant desk, a knowledge-graph writer, and a consensus engine that combines their "
        "views using subjective logic (it weighs belief, doubt and uncertainty, not just votes).",
        "Every agent is 'record-only' until it proves itself: about 20 sessions of calls that beat the "
        "market after costs with strong statistics in both halves of the sample. None has passed yet, so "
        "today the combined view is intentionally empty and agents cannot move money.",
        "The rule writer proposes new correlation rules. Each must now score at least 35/100 on quality "
        "(spans several kinds of data, ties to one company or place, sensible time window), must not "
        "duplicate an existing rule in disguise, starts on probation, and is retired if it never fires or "
        "is usually wrong. At most 40 synthetic rules live at once.",
    ]),
    ("6. Safety rails", [
        "Paper trading only, hard-coded to Alpaca's practice venue, with daily-loss, drawdown and "
        "order-failure halts. Agents have zero input to it.",
        "Every model answer is fact-checked: numbers must appear in the source data, tickers must exist, "
        "and invented subjects are discarded. Text from feeds is treated as evidence, never instructions.",
        "Only the TLS ingress publishes ports. Secrets fail closed. The audit trail is hash-chained.",
        "No individuals are tracked: the civic module watches agencies and vendors only.",
    ]),
    ("7. How we know it works", [
        "Fifteen end-to-end crisis replays run real-world shapes through every layer - Hormuz jamming "
        "with split sanctions ownership, Red Sea noise filtering, a Taiwan earthquake, an 8-K prompt-"
        "injection attempt, SMCI pre-filing puts, an NVDA export scandal, a solar-storm false alarm, "
        "Panama drought, a smart-money battleground, sensor failure, a Suez blockage, an SVB-style bank "
        "run, Black Sea grain collapse, a European gas shock, and an FDA rejection leak. Each one checks "
        "that the shock reaches contagion, portfolio risk, the digest, case files and the scenario prompt, "
        "and that older modules (swarm fusion, rule gates, signal grading, quant guards) behave.",
        "On top of that: chaos test suites Rounds 3 to 23 and three static checks across ~690 files.",
    ]),
    ("8. Running it, and running it without your PC", [
        "Locally: <i>make setup</i>, <i>make preflight</i>, then start the profiles with the Makefile. "
        "The dashboard is at https://localhost.",
        "Remotely today: the web front end is on Vercel; the back end runs on your PC and is reached through "
        "a Tailscale Funnel that exposes only /api/v1 and /health. If the PC is off, the back end is off.",
        "To switch the PC off for free: move the Docker stack to an always-free cloud machine (Oracle Cloud "
        "ARM, 4 CPUs / 24 GB), join it to Tailscale, re-run the same Funnel commands there, point Vercel's "
        "API_GATEWAY_URL at it, and redeploy the front end.",
    ]),
]

GLOSSARY = [
    ("AIS", "Ship transponder positions"), ("SAR", "Satellite radar that sees ships at night or through cloud"),
    ("ADS-B", "Aircraft position broadcasts"), ("13F / Form 4", "Fund holdings / insider trades filed with the SEC"),
    ("Veto gate", "A hard warning that blocks a bullish or bearish call"), ("Contagion hop", "One step of a shock spreading to the next company"),
    ("Brier score", "How well stated probabilities matched what happened"), ("Record-only", "Tracked and graded but not allowed to influence anything"),
]


def build() -> Path:
    OUT.parent.mkdir(parents=True, exist_ok=True)
    ss = getSampleStyleSheet()
    body = ParagraphStyle("b", parent=ss["BodyText"], fontSize=10.5, leading=14.5, spaceAfter=6)
    h1 = ParagraphStyle("h1", parent=ss["Title"], fontSize=24, textColor=colors.HexColor("#0f2a44"))
    h2 = ParagraphStyle("h2", parent=ss["Heading2"], textColor=colors.HexColor("#0f2a44"), spaceBefore=10)
    sub = ParagraphStyle("s", parent=body, textColor=colors.HexColor("#555555"), alignment=1)

    story = [Spacer(1, 1.6 * inch), Paragraph("Sentinel", h1),
             Paragraph("How the system works, in plain English", sub),
             Paragraph("December 2026", sub), Spacer(1, 0.4 * inch),
             Paragraph("A multi-domain early-warning and research platform that connects world events to "
                       "markets. Research only; paper trading only; nothing proven to beat the market yet.", sub),
             PageBreak()]
    for title, paras in SECTIONS:
        story.append(Paragraph(title, h2))
        if len(paras) > 2:
            story.append(ListFlowable([ListItem(Paragraph(p, body), leftIndent=12) for p in paras],
                                      bulletType="bullet", start="•"))
        else:
            story.extend(Paragraph(p, body) for p in paras)
    story.append(Paragraph("Glossary", h2))
    t = Table([["Term", "Meaning"]] + [list(g) for g in GLOSSARY], colWidths=[1.6 * inch, 4.9 * inch])
    t.setStyle(TableStyle([
        ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#0f2a44")), ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
        ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#bbbbbb")), ("FONTSIZE", (0, 0), (-1, -1), 9.5),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
    ]))
    story.append(t)

    def footer(canvas, doc):
        canvas.setFont("Helvetica", 8)
        canvas.setFillColor(colors.grey)
        canvas.drawRightString(LETTER[0] - 0.75 * inch, 0.5 * inch, f"Sentinel - How It Works  |  page {doc.page}")

    SimpleDocTemplate(str(OUT), pagesize=LETTER, leftMargin=0.85 * inch, rightMargin=0.85 * inch,
                      topMargin=0.8 * inch, bottomMargin=0.8 * inch, title="Sentinel - How It Works").build(
        story, onFirstPage=footer, onLaterPages=footer)
    return OUT


if __name__ == "__main__":
    print(build())

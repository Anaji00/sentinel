# Labelling the 100 releases (T1c)

Open `T1c labelling sheet.csv` in a spreadsheet. Each row is a passage from a company's earnings release. Fill in two columns from the text; open
`release_url` when the passage is not enough. Do not look up what any model said.

**direction**: what this release does to the company's **own forward guidance** (revenue, earnings or a similar outlook for a coming period).

| Write | When |
|---|---|
| raised | It says guidance went up |
| lowered | It says guidance went down, or was withdrawn |
| maintained | It says earlier guidance is unchanged or reaffirmed |
| initiated | It gives guidance for a period for the first time |
| stated | It gives guidance without saying whether it changed |
| none | No forward guidance of the company's own (past results and analyst estimates do not count) |
| unsure | You cannot tell |

**new_or_repeat**: write **new** if the guidance is given or changed in this release, **repeat** if it only restates guidance the company gave before
(for example "reaffirms"), and **unsure** if you cannot tell. Leave it blank when direction is `none`.

Use `note` for anything odd. Save as CSV with the same name. Partly filled is fine; say how far you got.

**Pass numbers (already fixed):** the Reader needs precision of at least 0.90 and recall of at least 0.80 against your labels. `unsure` rows are not counted.
Labelling takes perhaps one to two hours (a rough estimate).

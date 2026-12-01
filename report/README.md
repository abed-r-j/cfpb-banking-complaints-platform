# Technical report

| File | Content |
|---|---|
| [`CFPB_Complaints_Platform_Group11_Report.pdf`](CFPB_Complaints_Platform_Group11_Report.pdf) | The report, to read |
| [`CFPB_Complaints_Platform_Group11_Report.docx`](CFPB_Complaints_Platform_Group11_Report.docx) | The same report in the lecturer's Word template, to complete and submit |
| [`build/content.js`](build/content.js) | The text of the report |
| [`build/build_report.js`](build/build_report.js) | Fills the template with the text, the tables and the figures |
| [`build/finalize.ps1`](build/finalize.ps1) | Lets Microsoft Word update the table of contents and export the PDF |
| [`build/assets/`](build/assets) | The two figures made for the report (architecture as PNG, one dashboard screenshot) |

The other figures are read from `analytics/outputs/figures/` and `docs/assets/screenshots/`, so the
report shows the outputs of the analysis script and not a copy.

## Before submission

Four kinds of entries are left in square brackets because only the members can supply them:

- the school or department and the submission date on the cover page;
- the five student IDs, on the cover page and in Appendix C;
- the "Completed work" entry of each member in Appendix C, written by that member
  ([`docs/team/roles.md`](../docs/team/roles.md), section 6).

Enter them in a copy of the Word file. This repository is public: do not commit a version that contains
student IDs.

## Rebuild

The lecturer's template is not in the repository. With the template file at hand:

```powershell
cd report\build
npm install
node build_report.js "<path to the template .docx>"
powershell -ExecutionPolicy Bypass -File .\finalize.ps1
```

`build_report.js` prints the number of words from the executive summary to section 8 (the brief asks for
4,000 to 5,000, appendices excluded). Every figure quoted in the text comes from a file of this
repository; when the data is refreshed, update `build/content.js` from
`analytics/outputs/analysis_report.md` and `docs/evidence/` before rebuilding.

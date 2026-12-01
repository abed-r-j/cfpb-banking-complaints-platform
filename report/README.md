# Technical report

| File | Content |
|---|---|
| [`CFPB_Complaints_Platform_Group11_Report.pdf`](CFPB_Complaints_Platform_Group11_Report.pdf) | The report, to read |
| [`CFPB_Complaints_Platform_Group11_Report.docx`](CFPB_Complaints_Platform_Group11_Report.docx) | The same report in the lecturer's Word template, to submit |
| [`build/content.js`](build/content.js) | The text of the report |
| [`build/build_report.js`](build/build_report.js) | Fills the template with the text, the tables and the figures |
| [`build/finalize.ps1`](build/finalize.ps1) | Lets Microsoft Word update the table of contents and export the PDF |
| [`build/assets/`](build/assets) | The three figures made for the report (architecture as PNG, two dashboard screenshots) |

The five charts of the analysis are read from `analytics/outputs/figures/`, so the report shows the
outputs of the analysis script and not a copy.

## Rebuild

The lecturer's template is not in the repository. With the template file at hand:

```powershell
cd report\build
npm install
node build_report.js "<path to the template .docx>"
powershell -ExecutionPolicy Bypass -File .\finalize.ps1
```

The cover page (department, submission date, student IDs) and the "Completed work" entries of
Appendix C are in `build/content.js`, like the rest of the text: change them there and rebuild. A text
typed directly into the Word file is lost at the next rebuild.
`build_report.js` prints the number of words from the executive summary to section 8 (the brief asks for
4,000 to 5,000, appendices excluded). Every figure quoted in the text comes from a file of this
repository; when the data is refreshed, update `build/content.js` from
`analytics/outputs/analysis_report.md` and `docs/evidence/` before rebuilding.

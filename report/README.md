# Technical report

| File | Content |
|---|---|
| [`CFPB_Complaints_Platform_Group11_Report.pdf`](CFPB_Complaints_Platform_Group11_Report.pdf) | The report, to read |
| [`CFPB_Complaints_Platform_Group11_Report.docx`](CFPB_Complaints_Platform_Group11_Report.docx) | The same report in the lecturer's Word template: the public copy, with the student IDs in brackets. The copy to submit is built into `report/submission/` (see below) |
| [`build/content.js`](build/content.js) | The text of the report |
| [`build/build_report.js`](build/build_report.js) | Fills the template with the text, the tables and the figures |
| [`build/finalize.ps1`](build/finalize.ps1) | Lets Microsoft Word update the table of contents and export the PDF |
| [`build/assets/`](build/assets) | The three figures made for the report (architecture as PNG, two dashboard screenshots) |

The five charts of the analysis are read from `analytics/outputs/figures/`, so the report shows the
outputs of the analysis script and not a copy.

## Before submission

The copy in this folder is the public one. It has the department and the submission date, and it keeps
two kinds of entries in square brackets:

- the five student IDs, on the cover page and in Appendix C. They are personal data and this repository
  is public, so they are not stored in Git. `build_report.js` reads them from `build/private.json`
  (ignored by Git; copy `build/private.example.json` and enter the real IDs) and then writes the
  submission copy, with the IDs, to `report/submission/`, which Git ignores as well;
- the "Completed work" entry of each member in Appendix C, written by that member
  ([`docs/team/roles.md`](../docs/team/roles.md), section 6). Put each text under `contributions` in
  `build/private.json` and rebuild: a text typed directly into the Word file is lost at the next rebuild.

Submit the Word or PDF file of `report/submission/`, not the one of this folder.

## Rebuild

The lecturer's template is not in the repository. With the template file at hand:

```powershell
cd report\build
npm install
node build_report.js "<path to the template .docx>" --public    # the copy kept in Git
powershell -ExecutionPolicy Bypass -File .\finalize.ps1
node build_report.js "<path to the template .docx>"             # with build/private.json: the submission copy
powershell -ExecutionPolicy Bypass -File .\finalize.ps1 -Docx ..\submission\CFPB_Complaints_Platform_Group11_Report.docx
```

`build_report.js` prints the number of words from the executive summary to section 8 (the brief asks for
4,000 to 5,000, appendices excluded). Every figure quoted in the text comes from a file of this
repository; when the data is refreshed, update `build/content.js` from
`analytics/outputs/analysis_report.md` and `docs/evidence/` before rebuilding.

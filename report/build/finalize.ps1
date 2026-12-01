# Opens the built report in Microsoft Word, updates the table of contents,
# saves the document and exports it as PDF. Word must be installed and the
# document must not be open.
#
#   powershell -ExecutionPolicy Bypass -File .\finalize.ps1
param(
    [string]$Docx = (Join-Path $PSScriptRoot "..\CFPB_Complaints_Platform_Group11_Report.docx")
)

$ErrorActionPreference = "Stop"
$docxPath = (Resolve-Path $Docx).Path
$pdfPath = [System.IO.Path]::ChangeExtension($docxPath, ".pdf")

$word = New-Object -ComObject Word.Application
$word.Visible = $false
$word.DisplayAlerts = 0
try {
    $doc = $word.Documents.Open($docxPath, $false, $false)
    foreach ($toc in $doc.TablesOfContents) { $toc.Update() }
    $doc.Fields.Update() | Out-Null
    $doc.Save()
    $doc.ExportAsFixedFormat($pdfPath, 17)   # 17 = wdExportFormatPDF
    $pages = $doc.ComputeStatistics(2)       # 2 = wdStatisticPages
    $doc.Close($false)
    Write-Output "updated $docxPath"
    Write-Output "exported $pdfPath ($pages pages)"
}
finally {
    $word.Quit()
    [System.Runtime.InteropServices.Marshal]::ReleaseComObject($word) | Out-Null
}

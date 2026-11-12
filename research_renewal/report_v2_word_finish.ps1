param([string]$docx, [string]$pdf)
# Finishing step of build_report_v2.py (needs Microsoft Word): build up the UnicodeMath equations, refresh the TOC and
# fields, save the .docx in place and export a PDF next to it.
$w = New-Object -ComObject Word.Application
$w.Visible = $false
$w.DisplayAlerts = 0
try {
  $d = $w.Documents.Open($docx, $false, $false)
  if ($d.OMaths.Count -gt 0) { $d.OMaths.BuildUp() | Out-Null }
  foreach ($t in $d.TablesOfContents) { $t.Update() }
  $d.Fields.Update() | Out-Null
  $d.Save()
  if ($pdf) { $d.SaveAs2($pdf, 17) }
  "pages=$($d.ComputeStatistics(2)) words=$($d.ComputeStatistics(0)) equations=$($d.OMaths.Count)"
  $d.Close(0)
} finally { $w.Quit() }

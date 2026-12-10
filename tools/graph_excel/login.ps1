# One-time interactive sign-in to Microsoft Graph through the Windows account broker (WAM), which passes this
# Entra-joined PC's device identity (Ganit's "managed device" policy). Run in a normal PowerShell window:
#   powershell -NoExit -File tools\graph_excel\login.ps1 [result-file]
param([string]$ResultFile = "")

$host.UI.RawUI.WindowTitle = "Microsoft Graph sign-in for the Talend inventory"
Write-Host "Signing in to Microsoft Graph (Files.ReadWrite, User.Read). A Microsoft sign-in window will open..." -ForegroundColor Cyan
Import-Module Microsoft.Graph.Authentication
try {
    Connect-MgGraph -Scopes "Files.ReadWrite", "User.Read" -ContextScope CurrentUser -NoWelcome -ErrorAction Stop
    $me = Invoke-MgGraphRequest GET "/v1.0/me" -ErrorAction Stop
    $msg = "SIGNED IN " + $me.userPrincipalName + " scopes=" + ((Get-MgContext).Scopes -join ",")
    Write-Host $msg -ForegroundColor Green
    Write-Host "Done - you can close this window." -ForegroundColor Green
} catch {
    $msg = "ERROR " + $_.Exception.Message
    if ($_.Exception.InnerException) { $msg += " | INNER " + $_.Exception.InnerException.Message }
    Write-Host $msg -ForegroundColor Red
}
if ($ResultFile) { $msg | Out-File -FilePath $ResultFile -Encoding utf8 }

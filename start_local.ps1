# Starts a local SyncBoard demo: N server windows + M GUI clients on this laptop.
#   powershell -ExecutionPolicy Bypass -File .\start_local.ps1            (3 servers, 2 clients)
#   powershell -ExecutionPolicy Bypass -File .\start_local.ps1 -Servers 2 -Clients 1 -Drop 0.2
param([int]$Servers = 3, [int]$Clients = 2, [double]$Drop = 0)
$here = Split-Path -Parent $MyInvocation.MyCommand.Path
$extra = ""
if ($Drop -gt 0) { $extra = "--drop $Drop" }
for ($i = 1; $i -le $Servers; $i++) {
    $cmd = "Set-Location -LiteralPath '$here'; `$host.UI.RawUI.WindowTitle = 'SyncBoard server $i'; python -u server.py $extra"
    Start-Process powershell -ArgumentList "-NoExit", "-Command", $cmd
    if ($i -eq 1) { Start-Sleep -Seconds 4 } else { Start-Sleep -Seconds 1 }
}
Start-Sleep -Seconds 3
for ($i = 1; $i -le $Clients; $i++) {
    Start-Process python -ArgumentList "client.py" -WorkingDirectory $here
}

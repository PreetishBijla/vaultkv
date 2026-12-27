# Cuts follower1 off the Docker network, writes to the leader, reconnects, and checks
# that the follower catches up. Run from the project folder.

function Invoke-Vault($service, $port, $command) {
    $out = docker compose exec -T $service java -cp "lib/*" io.vaultkv.client.VaultCli --port $port @command 2>$null
    return ($out | Select-Object -Last 1)
}

function Wait-ForValue($key, $expected, $seconds) {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    while ($timer.Elapsed.TotalSeconds -lt $seconds) {
        if ((Invoke-Vault follower1 9091 @("get", $key)) -eq $expected) {
            return [int]$timer.Elapsed.TotalSeconds
        }
        Start-Sleep -Seconds 1
    }
    return $null
}

function Stop-Test($message) {
    Write-Host "FAIL: $message" -ForegroundColor Red
    exit 1
}

docker compose up --build -d
if ($LASTEXITCODE -ne 0) { Stop-Test "the cluster did not start" }

$run = Get-Date -Format "HHmmss"
$follower = docker compose ps -q follower1
$network = "vaultkv_default"

if ((Invoke-Vault leader 9090 @("put", "before-$run", "1")) -ne "OK") {
    Start-Sleep -Seconds 5 # the leader may still be starting
    if ((Invoke-Vault leader 9090 @("put", "before-$run", "1")) -ne "OK") { Stop-Test "cannot write to the leader" }
}
if ($null -eq (Wait-ForValue "before-$run" "1" 30)) { Stop-Test "replication is not working before the partition" }
Write-Host "Replication works. Disconnecting follower1..."

docker network disconnect $network $follower
if ($LASTEXITCODE -ne 0) { Stop-Test "could not disconnect follower1" }
try {
    foreach ($i in 1..10) {
        if ((Invoke-Vault leader 9090 @("put", "during-$run-$i", "$i")) -ne "OK") { Stop-Test "write $i failed" }
    }
    Invoke-Vault leader 9090 @("delete", "before-$run") | Out-Null
    $seen = Invoke-Vault follower1 9091 @("get", "during-$run-10")
    if ($seen -ne "(not found)") { Stop-Test "follower1 was not cut off (got '$seen')" }
    Write-Host "Wrote 10 keys and deleted 1 while follower1 was cut off. Waiting 30s..."
    Start-Sleep -Seconds 30
}
finally {
    docker network connect --alias follower1 $network $follower
    Write-Host "Reconnected follower1."
}

$took = Wait-ForValue "during-$run-10" "10" 60
if ($null -eq $took) { Stop-Test "follower1 did not catch up within 60s" }
foreach ($i in 1..10) {
    if ((Invoke-Vault follower1 9091 @("get", "during-$run-$i")) -ne "$i") { Stop-Test "key $i is missing" }
}
if ((Invoke-Vault follower1 9091 @("get", "before-$run")) -ne "(not found)") { Stop-Test "the delete was lost" }

Write-Host "PASS: follower1 caught up about ${took}s after reconnecting, including the delete." -ForegroundColor Green

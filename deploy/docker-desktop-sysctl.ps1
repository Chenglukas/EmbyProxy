# 在 Docker Desktop 的 Linux VM 里抬 socket 缓冲上限（WSL2 后端）。
#
# 为什么要单独一个脚本：
#   net.core.rmem_max / wmem_max 是 socket 缓冲的硬顶。容器会对每条连接请求
#   32 MiB 的 SO_RCVBUF/SO_SNDBUF，内核把它夹到这两项；Docker Desktop 里容器
#   的 /proc/sys/net/core 根本看不到它们（子 netns 只暴露 somaxconn / xfrm_*），
#   写进 compose 的 sysctls 会直接启动失败。能改的地方只有跑引擎的那个 VM。
#
# 为什么不用 sysctl 命令：
#   docker-desktop 这个 WSL 发行版里常常没有 sysctl 二进制（会报
#   "execvpe(sysctl) failed: No such file or directory"），所以默认直接写
#   /proc/sys/net/core/*，写不进去才回退到 sysctl。
#
# 用法（在仓库根目录）：
#   powershell -ExecutionPolicy Bypass -File deploy\docker-desktop-sysctl.ps1
#
# 注意：Docker Desktop 重启后 VM 会重建，这两项回落到 212992，脚本要在每次
# 启动 Docker Desktop 之后重跑一次（丢进「启动」文件夹即可）。
#
# 期望输出：
#   after  : rmem_max=33554432 wmem_max=33554432
#
# 32 MiB 就够：代理每条连接请求 32 MiB，内核会按 2 倍记账，但 getsockopt
# 回读只要 >= 请求值就算完整接受，实测 33554432 时 clamped=false。

param(
    [int]$Bytes = 33554432,          # 32 MiB = 代理单连接请求值；64 MiB 也可以，只是没必要
    [string]$Distro = 'docker-desktop',
    [switch]$Quiet
)

$ErrorActionPreference = 'Stop'

function Get-VmValue([string]$distro, [string]$path) {
    $out = & wsl -d $distro -e cat $path 2>$null
    if ($LASTEXITCODE -ne 0) { return $null }
    return (($out -join "`n").Trim())
}

function Set-VmValue([string]$distro, [string]$path, [int]$bytes) {
    # 1) 直接写 /proc：不依赖发行版里有没有 sysctl
    & wsl -d $distro -e sh -c "printf '%s' $bytes > $path" 2>$null | Out-Null
    if ($LASTEXITCODE -eq 0) { return 'procfs' }
    # 2) 回退 sysctl
    $key = 'net.core.' + ($path -replace '^/proc/sys/net/core/', '')
    & wsl -d $distro -e sysctl -w "$key=$bytes" 2>$null | Out-Null
    if ($LASTEXITCODE -eq 0) { return 'sysctl' }
    return $null
}

$engine = & docker info --format '{{.OperatingSystem}}' 2>$null
if ($LASTEXITCODE -ne 0) {
    Write-Error "docker 连不上：先启动 Docker Desktop 再跑这个脚本。"
}

$rmemPath = '/proc/sys/net/core/rmem_max'
$wmemPath = '/proc/sys/net/core/wmem_max'
$before = Get-VmValue $Distro $rmemPath
if ($null -eq $before) {
    Write-Error "无法进入 WSL 发行版 '$Distro'。本机是 Hyper-V 后端时请手动在 Docker Desktop 的 VM 里执行：" +
        " sysctl -w net.core.rmem_max=$Bytes net.core.wmem_max=$Bytes"
}

$modeR = Set-VmValue $Distro $rmemPath $Bytes
$modeW = Set-VmValue $Distro $wmemPath $Bytes
if ($null -eq $modeR -or $null -eq $modeW) {
    Write-Error "写入失败（rmem=$modeR wmem=$modeW）。确认 WSL 发行版名正确，或试 wsl -d $Distro -u root。"
}

$after = Get-VmValue $Distro $rmemPath
$afterWrite = Get-VmValue $Distro $wmemPath
if (-not $Quiet) {
    Write-Host "engine : $engine"
    Write-Host "mode   : rmem=$modeR wmem=$modeW"
    Write-Host "before : rmem_max=$before"
    Write-Host "after  : rmem_max=$after wmem_max=$afterWrite"
}
if ($after -ne "$Bytes" -or $afterWrite -ne "$Bytes") {
    Write-Error "写入没生效：期望 $Bytes，实际 rmem_max=$after wmem_max=$afterWrite"
}
Write-Host "ok：容器里请求 32 MiB 的 SO_RCVBUF/SO_SNDBUF 现在会被完整接受（docker restart embyproxy 后生效，启动日志 effective 应等于 requested）。"

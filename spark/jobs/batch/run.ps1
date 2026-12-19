[CmdletBinding(DefaultParameterSetName='Demo')]
param(
    [Parameter(ParameterSetName='Demo')][switch]$Demo,
    [Parameter(Mandatory,ParameterSetName='Real')][string]$Plan,
    [Parameter(ParameterSetName='Real')][string]$InputRoot="data/openmeteo",
    [Parameter(ParameterSetName='Real')][string]$OpenAQRoot="data/openaq/raw",
    [Parameter(Mandatory,ParameterSetName='Real')][switch]$ConfirmSandboxScope,
    [ValidateSet(1,2)][int]$Cores=2,
    [ValidateRange(1,5)][int]$Repeat=1,
    [switch]$Compare,
    [switch]$Replay,
    [string]$Docker="docker",
    [string]$Logs="data/batch-runs"
)
$ErrorActionPreference="Stop"
$bin=(Get-Command $Docker -CommandType Application).Source
$env:Path="$(Split-Path $bin);$env:Path"
$extra=@()
if ($PSCmdlet.ParameterSetName -eq 'Real') {
    if (!$ConfirmSandboxScope) { throw "Sandbox inventory confirmation required" }
    $extra += @("--config",$Plan,"--cache",$InputRoot,"--archive",$OpenAQRoot)
}
if ($Compare) { $extra += "--compare" }
if ($Replay) { $extra += "--replay" }
python "$PSScriptRoot/launch.py" --cores $Cores --repeat $Repeat --logs $Logs @extra
if ($LASTEXITCODE) { throw "Pipeline failed, see run log" }

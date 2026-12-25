<#
.SYNOPSIS
  Signs a release .zip or an .esriAddInX with ArcGIS Pro's own signing tool.
.DESCRIPTION
  Run on a Windows computer with ArcGIS Pro installed. The file is replaced
  with its signed version only after the new signature has been checked.
  See docs/SIGNING.md.
.EXAMPLE
  az login
  .\tools\signing\sign-addin.ps1 -Path .\ArcGISPro-GeoParquet-Addin-v0.9.2.zip -KeyVaultUrl https://example.vault.azure.net/ -CertificateName addin-signing
.EXAMPLE
  .\tools\signing\sign-addin.ps1 -Path .\ArcGISPro-GeoParquet-Addin-v0.9.2.zip -IssuedTo "County of Fresno"
.EXAMPLE
  .\tools\signing\sign-addin.ps1 -Path .\DuckDBGeoparquet.esriAddInX -PfxPath .\test.pfx -AllowUntrusted
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Path,

    # Certificate in Azure Key Vault. Sign in first with: az login
    [Parameter(Mandatory, ParameterSetName = 'KeyVault')][string]$KeyVaultUrl,
    [Parameter(Mandatory, ParameterSetName = 'KeyVault')][string]$CertificateName,

    # Certificate in the Windows certificate store, including one on a USB token.
    [Parameter(Mandatory, ParameterSetName = 'Store')][string]$IssuedTo,

    # Test certificate in a file. The script asks for its password.
    [Parameter(Mandatory, ParameterSetName = 'Pfx')][string]$PfxPath,

    [switch]$AllowUntrusted,
    [string]$SignTool = "$env:ProgramFiles\ArcGIS\Pro\bin\ArcGISSignAddIn.exe"
)

$ErrorActionPreference = 'Stop'

if (-not (Test-Path -LiteralPath $SignTool)) {
    throw "ArcGISSignAddIn.exe was not found at $SignTool. Install ArcGIS Pro, or pass -SignTool."
}
$source = Get-Item -LiteralPath $Path
if ($source.Extension -notin '.zip', '.esriAddInX') { throw 'Path must be a .zip or an .esriAddInX file.' }

$work = Join-Path ([System.IO.Path]::GetTempPath()) ("sign-addin-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $work | Out-Null
try {
    $contents = Join-Path $work 'contents'
    if ($source.Extension -eq '.zip') {
        Expand-Archive -LiteralPath $source.FullName -DestinationPath $contents
    }
    else {
        New-Item -ItemType Directory -Path $contents | Out-Null
        Copy-Item -LiteralPath $source.FullName -Destination $contents
    }
    $addins = @(Get-ChildItem -LiteralPath $contents -Recurse -File | Where-Object Extension -eq '.esriAddInX')
    if ($addins.Count -ne 1) { throw "Expected one .esriAddInX in $($source.Name), found $($addins.Count)." }
    $addin = $addins[0].FullName

    $toolArguments = switch ($PSCmdlet.ParameterSetName) {
        'KeyVault' { "/kvu:$KeyVaultUrl", "/kvc:$CertificateName" }
        'Store' { "/n:`"$IssuedTo`"" }
        'Pfx' {
            $pfx = (Resolve-Path -LiteralPath $PfxPath).ProviderPath
            $password = (New-Object System.Management.Automation.PSCredential(
                    'pfx', (Read-Host "Password for $PfxPath" -AsSecureString))).GetNetworkCredential().Password
            "/c:`"$pfx`"", "/p:`"$password`""
        }
    }

    # Start-Process waits for the tool even if it is a windowed program.
    $process = Start-Process -FilePath $SignTool -ArgumentList (@("`"$addin`"") + $toolArguments + '/s') -Wait -PassThru
    Write-Host "ArcGISSignAddIn.exe finished with exit code $($process.ExitCode)."

    # Esri does not document the exit codes, so the signature itself decides.
    & (Join-Path $PSScriptRoot 'verify-addin-signature.ps1') -Path $addin -AllowUntrusted:$AllowUntrusted

    if ($source.Extension -eq '.zip') {
        $signedZip = Join-Path $work 'signed.zip'
        Compress-Archive -Path (Join-Path $contents '*') -DestinationPath $signedZip
        Copy-Item -LiteralPath $signedZip -Destination $source.FullName -Force
    }
    else {
        Copy-Item -LiteralPath $addin -Destination $source.FullName -Force
    }
    Write-Host "Signed: $($source.FullName)"
}
finally { Remove-Item -LiteralPath $work -Recurse -Force }

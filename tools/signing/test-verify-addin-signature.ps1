<#
.SYNOPSIS
  Tests verify-addin-signature.ps1 against a real built add-in.
.DESCRIPTION
  Signs copies of the add-in with a throwaway certificate through Windows' own
  packaging library, then checks that good files pass and bad files fail.
  It does not run Esri's ArcGISSignAddIn.exe, which only ships with ArcGIS Pro.
#>
[CmdletBinding()]
param([Parameter(Mandatory)][string]$AddIn)

$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName WindowsBase
Add-Type -AssemblyName System.IO.Compression.FileSystem

$verify = Join-Path $PSScriptRoot 'verify-addin-signature.ps1'
$work = Join-Path ([System.IO.Path]::GetTempPath()) ("verify-test-" + [guid]::NewGuid())
New-Item -ItemType Directory -Path $work | Out-Null

function Assert-Fails([string]$Name, [string]$Message, [scriptblock]$Action) {
    $failure = $null
    try { & $Action } catch { $failure = $_.Exception.Message }
    if (-not $failure) { throw "FAILED: $Name was accepted." }
    if ($failure -notlike "*$Message*") { throw "FAILED: $Name was rejected for the wrong reason: $failure" }
    Write-Host "ok: $Name is rejected"
}

$certificate = New-SelfSignedCertificate -Type CodeSigningCert -Subject 'CN=Throwaway signing test' `
    -CertStoreLocation Cert:\CurrentUser\My -NotAfter (Get-Date).AddDays(1) `
    -Provider 'Microsoft Enhanced RSA and AES Cryptographic Provider'
try {
    $unsigned = Join-Path $work 'unsigned.esriAddInX'
    $signed = Join-Path $work 'signed.esriAddInX'
    $tampered = Join-Path $work 'tampered.esriAddInX'
    Copy-Item -LiteralPath $AddIn -Destination $unsigned

    $zip = [System.IO.Compression.ZipFile]::OpenRead((Resolve-Path -LiteralPath $AddIn).ProviderPath)
    try {
        Write-Host "Add-in already has [Content_Types].xml: $([bool]($zip.Entries | Where-Object FullName -eq '[Content_Types].xml'))"
        $reader = New-Object System.IO.StreamReader(($zip.Entries | Where-Object FullName -eq 'Config.daml').Open())
        try { [xml]$daml = $reader.ReadToEnd() } finally { $reader.Dispose() }
    }
    finally { $zip.Dispose() }
    $version = $daml.ArcGIS.AddInInfo.version

    # Repackage the add-in's files as a package Windows can sign.
    $package = [System.IO.Packaging.Package]::Open($signed, [System.IO.FileMode]::Create)
    $zip = [System.IO.Compression.ZipFile]::OpenRead((Resolve-Path -LiteralPath $AddIn).ProviderPath)
    try {
        $parts = New-Object 'System.Collections.Generic.List[System.Uri]'
        foreach ($entry in $zip.Entries | Where-Object { $_.Name -and $_.Name -ne '[Content_Types].xml' }) {
            $uri = [System.IO.Packaging.PackUriHelper]::CreatePartUri(
                (New-Object System.Uri([uri]::EscapeUriString($entry.FullName.Replace('\', '/')), [System.UriKind]::Relative)))
            $part = $package.CreatePart($uri, 'application/octet-stream')
            $from = $entry.Open(); $to = $part.GetStream()
            try { $from.CopyTo($to) } finally { $from.Dispose(); $to.Dispose() }
            $parts.Add($uri)
        }
        $package.Flush()
        $manager = New-Object System.IO.Packaging.PackageDigitalSignatureManager($package)
        $manager.CertificateOption = [System.IO.Packaging.CertificateEmbeddingOption]::InSignaturePart
        $manager.HashAlgorithm = 'http://www.w3.org/2001/04/xmlenc#sha256'
        [void]$manager.Sign($parts, $certificate)
    }
    finally { $package.Close(); $zip.Dispose() }

    Copy-Item -LiteralPath $signed -Destination $tampered
    $zip = [System.IO.Compression.ZipFile]::Open($tampered, [System.IO.Compression.ZipArchiveMode]::Update)
    try {
        $stream = ($zip.Entries | Where-Object FullName -eq 'Config.daml').Open()
        try { [void]$stream.Seek(0, [System.IO.SeekOrigin]::End); $stream.WriteByte(32) } finally { $stream.Dispose() }
    }
    finally { $zip.Dispose() }

    & $verify -Path $signed -ExpectedVersion $version -AllowUntrusted
    Write-Host 'ok: a signed add-in is accepted'
    Assert-Fails 'an unsigned add-in' 'is not signed' { & $verify -Path $unsigned -AllowUntrusted }
    Assert-Fails 'a changed add-in' 'is not valid' { & $verify -Path $tampered -AllowUntrusted }
    Assert-Fails 'a self-signed certificate' 'not trusted' { & $verify -Path $signed }
    Assert-Fails 'the wrong version' 'was expected' { & $verify -Path $signed -ExpectedVersion '0.0.0' -AllowUntrusted }
}
finally {
    Remove-Item -LiteralPath "Cert:\CurrentUser\My\$($certificate.Thumbprint)" -Force
    Remove-Item -LiteralPath $work -Recurse -Force
}

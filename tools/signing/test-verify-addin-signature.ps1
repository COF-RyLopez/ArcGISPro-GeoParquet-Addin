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
Add-Type -AssemblyName System.IO.Compression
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

    # Add the content-type list that turns the add-in's zip into a package Windows
    # can sign. Its files stay as they are: Windows PowerShell cannot write large
    # package parts, because they need isolated storage that it does not have.
    Copy-Item -LiteralPath $AddIn -Destination $signed
    $zip = [System.IO.Compression.ZipFile]::Open($signed, [System.IO.Compression.ZipArchiveMode]::Update)
    try {
        $reader = New-Object System.IO.StreamReader(($zip.Entries | Where-Object FullName -eq 'Config.daml').Open())
        try { [xml]$daml = $reader.ReadToEnd() } finally { $reader.Dispose() }

        $types = $zip.Entries | ForEach-Object { [System.IO.Path]::GetExtension($_.Name).TrimStart('.').ToLowerInvariant() } |
            Where-Object { $_ } | Sort-Object -Unique |
            ForEach-Object { "<Default Extension=`"$_`" ContentType=`"application/octet-stream`"/>" }
        $writer = New-Object System.IO.StreamWriter($zip.CreateEntry('[Content_Types].xml').Open())
        try { $writer.Write("<Types xmlns=`"http://schemas.openxmlformats.org/package/2006/content-types`">$(-join $types)</Types>") }
        finally { $writer.Dispose() }
    }
    finally { $zip.Dispose() }
    $version = $daml.ArcGIS.AddInInfo.version

    $package = [System.IO.Packaging.Package]::Open($signed, [System.IO.FileMode]::Open)
    try {
        $parts = New-Object 'System.Collections.Generic.List[System.Uri]'
        foreach ($part in $package.GetParts()) { $parts.Add($part.Uri) }
        Write-Host "Signing $($parts.Count) files"
        $manager = New-Object System.IO.Packaging.PackageDigitalSignatureManager($package)
        $manager.CertificateOption = [System.IO.Packaging.CertificateEmbeddingOption]::InSignaturePart
        $manager.HashAlgorithm = 'http://www.w3.org/2001/04/xmlenc#sha256'
        [void]$manager.Sign($parts, $certificate)
    }
    finally { $package.Close() }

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

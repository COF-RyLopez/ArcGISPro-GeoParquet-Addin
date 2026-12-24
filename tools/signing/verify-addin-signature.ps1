<#
.SYNOPSIS
  Fails unless an .esriAddInX file carries a valid digital signature.
.DESCRIPTION
  Reads the signature as an Open Packaging Conventions package signature and
  checks that it is intact, that the certificate is current, meant for code
  signing, and chains to a root this computer trusts. Needs Windows, but not
  ArcGIS Pro. ArcGIS Pro's Add-In Manager remains the final word on whether
  Pro accepts the file.
.PARAMETER ExpectedVersion
  Also require this version in the add-in's Config.daml, such as 0.9.2.
.PARAMETER AllowUntrusted
  Accept a certificate this computer does not trust. For self-signed test
  certificates only.
#>
[CmdletBinding()]
param(
    [Parameter(Mandatory)][string]$Path,
    [string]$ExpectedVersion,
    [switch]$AllowUntrusted
)

$ErrorActionPreference = 'Stop'
Add-Type -AssemblyName WindowsBase
Add-Type -AssemblyName System.IO.Compression.FileSystem

$fullPath = (Resolve-Path -LiteralPath $Path).ProviderPath

if ($ExpectedVersion) {
    $zip = [System.IO.Compression.ZipFile]::OpenRead($fullPath)
    try {
        $entry = $zip.Entries | Where-Object { $_.FullName -eq 'Config.daml' } | Select-Object -First 1
        if (-not $entry) { throw "$fullPath has no Config.daml, so it is not an add-in." }
        $reader = New-Object System.IO.StreamReader($entry.Open())
        try { [xml]$daml = $reader.ReadToEnd() } finally { $reader.Dispose() }
    }
    finally { $zip.Dispose() }
    $version = $daml.ArcGIS.AddInInfo.version
    if ($version -ne $ExpectedVersion) {
        throw "The add-in is version $version, but version $ExpectedVersion was expected."
    }
}

$package = [System.IO.Packaging.Package]::Open(
    $fullPath, [System.IO.FileMode]::Open, [System.IO.FileAccess]::Read, [System.IO.FileShare]::Read)
try {
    $manager = New-Object System.IO.Packaging.PackageDigitalSignatureManager($package)
    if (-not $manager.IsSigned) { throw "$fullPath is not signed." }

    # $false: check every signature instead of stopping at the first bad one.
    $result = $manager.VerifySignatures($false)
    if ($result -ne [System.IO.Packaging.VerifyResult]::Success) {
        throw "The signature on $fullPath is not valid: $result."
    }

    foreach ($signature in $manager.Signatures) {
        if (-not $signature.Signer) { throw 'The signature does not include its certificate.' }
        $certificate = New-Object System.Security.Cryptography.X509Certificates.X509Certificate2($signature.Signer)
        Write-Host "Signed by: $($certificate.Subject)"
        Write-Host "Issued by: $($certificate.Issuer)"
        Write-Host "Certificate expires: $($certificate.NotAfter.ToString('yyyy-MM-dd'))"

        # Pro reports an expired certificate as Invalid, so check this even for test certificates.
        $now = Get-Date
        if ($now -lt $certificate.NotBefore -or $now -gt $certificate.NotAfter) {
            throw 'The certificate has expired or is not valid yet.'
        }

        if ($AllowUntrusted) {
            Write-Warning 'Trust was not checked. Do not publish this file.'
            continue
        }

        $chain = New-Object System.Security.Cryptography.X509Certificates.X509Chain
        # 1.3.6.1.5.5.7.3.3 is the code-signing key usage.
        [void]$chain.ChainPolicy.ApplicationPolicy.Add(
            (New-Object System.Security.Cryptography.Oid('1.3.6.1.5.5.7.3.3')))
        if (-not $chain.Build($certificate)) {
            $reasons = ($chain.ChainStatus | ForEach-Object { $_.StatusInformation.Trim() }) -join ' '
            throw "The certificate is not trusted for code signing: $reasons"
        }
    }
}
finally { $package.Close() }

Write-Host "Signature OK: $fullPath"

# Signing the add-in

Some organizations set ArcGIS Pro to load only add-ins signed by a trusted
publisher. A signature also shows who published the file and that nobody changed
it. Esri's reference is
[Digitally signed add-ins and configurations](https://github.com/Esri/arcgis-pro-sdk/wiki/ProGuide-Digitally-signed-add-ins-and-configurations).

Signing is off until the repository variable `REQUIRE_SIGNED_ADDIN` is `true`.
Until then, a version tag publishes an unsigned release as before.

## Why one step runs on a Windows PC

Add-ins are signed with `ArcGISSignAddIn.exe`, which comes with ArcGIS Pro.
Windows' `signtool.exe` cannot sign them, and GitHub's build machines do not
have ArcGIS Pro. The certificate and its password therefore never need to be
stored in GitHub. Never commit them.

## Certificate

- Buy an organization-validated (OV) code-signing certificate from a commercial
  certificate authority. Computers outside the County do not trust certificates
  from an internal County authority or self-signed ones.
- The private key must be on certified hardware: Azure Key Vault (Premium tier,
  RSA-HSM key), or a USB token. Commercial certificates no longer come as `.pfx`
  files.
- Key Vault signatures are recognized by ArcGIS Pro 3.6 and later. This add-in
  also supports 3.5, so test a Key Vault-signed build there before relying on it.
- Azure Artifact Signing (formerly Trusted Signing) does not fit. It does not
  release the certificate to other tools, and `ArcGISSignAddIn.exe` has no option
  for it.
- **Certificates last about 15 months at most.** Esri's guide says a signature
  becomes invalid once its certificate expires, and describes no timestamping
  that would prevent it. Sign and publish the current version again with the
  renewed certificate before the old one expires.

## Set up once

1. For Key Vault, install the Azure CLI on the PC that has ArcGIS Pro and give
   the person who signs the **Key Vault Certificate User** role. For a USB token,
   install its driver so that the certificate shows in the Windows certificate
   store.
2. In the repository settings, under **Secrets and variables > Actions >
   Variables**, add `REQUIRE_SIGNED_ADDIN` with the value `true`.
3. After the first signed release, remove the "not digitally signed" sentence
   from the README.

## Each release

1. Push the version tag. The build makes a **draft** GitHub release and leaves
   ArcGIS Online alone.
2. Download the zip from the draft release to the PC and sign it in place:

   ```powershell
   # Azure Key Vault
   az login
   .\tools\signing\sign-addin.ps1 -Path .\ArcGISPro-GeoParquet-Addin-v0.9.2.zip -KeyVaultUrl https://<vault>.vault.azure.net/ -CertificateName <name>

   # USB token
   .\tools\signing\sign-addin.ps1 -Path .\ArcGISPro-GeoParquet-Addin-v0.9.2.zip -IssuedTo "<name on the certificate>"
   ```

3. Edit the draft release, delete its unsigned zip and upload the signed one
   with the same name. Do not press **Publish release**, because that skips the
   check.
4. Run the **Publish signed release** workflow with the tag. It stops if the
   add-in is unsigned, changed, expired, from an untrusted certificate, or the
   wrong version. Otherwise it publishes the release and updates ArcGIS Online.

## Try it without buying a certificate

On a Windows PC with ArcGIS Pro, make a throwaway certificate and sign a copy of
a built add-in:

```powershell
$cert = New-SelfSignedCertificate -Type CodeSigningCert -Subject "CN=GeoParquet signing test" -CertStoreLocation Cert:\CurrentUser\My
Export-PfxCertificate -Cert $cert -FilePath .\test.pfx -Password (Read-Host "New password" -AsSecureString)
.\tools\signing\sign-addin.ps1 -Path .\DuckDBGeoparquet.esriAddInX -PfxPath .\test.pfx -AllowUntrusted
```

The script should end with `Signed:`, and the Add-In Manager in ArcGIS Pro should
show the add-in's signature as untrusted. Delete `test.pfx` and the certificate
afterwards.

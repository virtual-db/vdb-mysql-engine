# TLS

**To the Source** VDB does what the `mysql` client does by default (`--ssl-mode=PREFERRED`). It uses TLS when the
Source offers it and connects unencrypted when it does not. The certificate is **not checked**, so there is nothing to
set up for any Source, self-signed or not.

This protects against someone reading the traffic of an encrypted connection, not against someone who can intercept it:
they can pose as the Source, or remove the TLS offer and read everything.

**To check the certificate** set `VDB_SOURCE_SSL_CA` to a PEM file of the CA that signed it, mounted into the
container. As with `mysql --ssl-ca` (`VERIFY_CA`), TLS is then required and the certificate chain is checked against
that file only. The host name is not checked.

**Passwords** are never sent unencrypted. Without TLS, VDB encrypts a password with the Source's RSA public key, as
`mysql --get-server-public-key` does.

**From clients** `mysqld` offers TLS with its own generated certificate, or with yours from
`VDB_CLIENT_TLS_CERT_FILE` and `VDB_CLIENT_TLS_KEY_FILE`. Accounts that `REQUIRE SSL` on the Source require it in VDB.

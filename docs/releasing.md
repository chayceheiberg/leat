# Releasing Leat

This is for maintainers. A release is a version tag; a workflow does the rest, apart from one
button that only a person should press. Nothing here is automatic until the one-time setup below is
done.

## One-time setup

### 1. The group ID (this is permanent)

The group ID is the first part of every user's dependency line, and it can never change for
published versions. It is set in one place, `group` in [build.gradle.kts](../build.gradle.kts).
It is `io.github.chayceheiberg`, because the `leat.dev` domain belongs to someone else. Maven
Central verifies this namespace when you create a public repository on your GitHub account with
the name the portal asks for (step 2).

The Java packages (`dev.leat...`) do not have to match the group ID, so no code changes.

### 2. Central Portal account

1. Sign in at <https://central.sonatype.com> and add the namespace `io.github.chayceheiberg` and verify it (the portal shows the repository name to create).
2. Generate a **user token** (username and password pair) for publishing. Use this token, not your
   account password.

### 3. Signing key

Central requires every file to be signed with a PGP key whose public half is on a public key server.

```
gpg --full-generate-key                        # RSA 4096, with a passphrase
gpg --keyserver keyserver.ubuntu.com --send-keys <KEY_ID>
gpg --armor --export-secret-keys <KEY_ID>      # the text for the SIGNING_KEY secret
```

Keep the secret key and its passphrase in a password manager. Anyone with them can sign as you.

### 4. GitHub settings

In the repository: **Settings → Environments → New environment**, named `maven-central`. Add
**Required reviewers** (yourself) so no release runs without your approval, and add these secrets
to that environment:

| Secret | Value |
|---|---|
| `MAVEN_CENTRAL_USERNAME` | The portal token's username |
| `MAVEN_CENTRAL_PASSWORD` | The portal token's password |
| `SIGNING_KEY` | The armored secret key from step 3, the whole block |
| `SIGNING_KEY_PASSWORD` | The key's passphrase |

## Making a release

1. Make sure `main` is green and has what you want to ship.
2. Tag the commit and push the tag. Versions look like `v0.1.0`:

   ```
   git tag v0.1.0
   git push origin v0.1.0
   ```

3. The **Release** workflow checks the tag is a version and points at a commit on `main`, builds
   and tests, signs, and uploads to the Central Portal. Approve it if you set required reviewers.
4. Open <https://central.sonatype.com/publishing/deployments>, look over the deployment, and press
   **Publish**. This step cannot be undone: a published version is permanent. The first
   publication can take a while to appear in search.
5. Afterwards, update the install section of the README with the real dependency lines, and create
   a GitHub release for the tag.

`main` builds a snapshot of the next version, now `0.2.0-SNAPSHOT`. The release version comes only from the tag,
so there is no version commit to make before a release. After one, raise the snapshot version in
[build.gradle.kts](../build.gradle.kts), so that `main` counts as newer than what was just published.

## Trying it without publishing

```
./gradlew publishToMavenLocal -Dmaven.repo.local=/some/scratch/dir
```

This builds the jar, sources, javadoc and POM without signing. A release version with no signing key
is refused on purpose: `-PreleaseVersion=...` fails unless a key is configured.

## Before the first release

- Check the name `leat` is not taken on Maven Central or by a well-known project.
- Decide how much of the API you want to promise. `0.x` versions may change freely, which is what the
  README says today. Types such as `Batch`, `Receiver` and the operators are public so that
  advanced users can build pipelines, and releasing makes them something people can depend on.
- Resolve the open questions in section 10 of [language.md](language.md), especially those that
  change results.

## JitPack (optional, before Central)

[jitpack.yml](../jitpack.yml) lets people use a tagged version through
[JitPack](https://jitpack.io) as `com.github.chayceheiberg:leat:<tag>`, without waiting for Central.
It has not been tried against JitPack itself. Test with a tag in a fork before telling anyone to
use it.

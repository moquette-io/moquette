---
name: Release checklist
about: Create a release checklist
title: 'Release checklist x.y.z'
labels: ''
assignees: '@andsel'

---

## Release checklist

- [ ] If creating a new minor version, fork the version branch from `main` and push it on `moquette-io/moquette` repository.
- [ ] In the release branch update version in every place the previous patch was used.
- [ ] Verify it builds correctly, `./mvnw clean package`.
- [ ] Create a draft release in GitHub with Release notes generated from Changelog and git commits, highlighting breaking changes.
- [ ] Create `tar.gz` distribution
  - [ ] `./mvnw clean package -pl distribution -am -Dmaven.test.skip=true`. 
  - [ ] verify the artifact, maybe with some scripts in `test_tools/`.
- [ ] Add the `tar.gz` distribution to the release.
- [ ] Finalize the release to generate the tag on the branch
  - [ ] Check the tag exists, eventually manually create: `git tag -a v0.18.2 -m "Release v0.18.2"` and `git push upstream v0.18.2`.
- [ ] Update `README.md` on `main` to reference the new version.
- [ ] Forward port the Changelog on `main` branch.
- [ ] Verify with JBang script is pulled from JitPack.
- [ ] Check Jitpack, go on UI search the tag and press `Get it`
  - [ ] verify it's correclty deployed `curl -sI https://jitpack.io/com/github/moquette-io/moquette/moquette-broker/v0.18.3/moquette-broker-v0.18.3.pom | head -1`
 - [ ] Verify build logs with `curl -s https://jitpack.io/com/github/moquette-io/moquette/v0.18.3/build.log`

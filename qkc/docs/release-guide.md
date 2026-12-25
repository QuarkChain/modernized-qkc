# Publish a QKC testnet release

Choose a tested commit that contains the [release workflow](../../.github/workflows/qkc-release.yml)
and the intended [testnet configuration](../config/testnet/), including the bootnode ENR.
The tag sets the QKC version shown by `cluster --version`.

Use a new tag such as `qkc-v0.1.0-rc.3` for a release candidate or `qkc-v0.1.0` for a stable release.
Set `commit` and `tag` in a clone whose `origin` points to `QuarkChain/modernized-qkc`.

```sh
commit='<tested-commit-sha>'
tag=qkc-v0.1.0-rc.3
git tag "$tag" "$commit" && git push origin "refs/tags/$tag"
```

Follow **QKC testnet release** in [GitHub Actions](https://github.com/QuarkChain/modernized-qkc/actions).
After it succeeds, open the tag in [Releases](https://github.com/QuarkChain/modernized-qkc/releases)
and confirm it lists the Linux amd64, macOS arm64 and macOS amd64 archives plus `SHA256SUMS`.

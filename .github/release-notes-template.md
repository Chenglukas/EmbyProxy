<!--
  发布说明模板。由 .github/workflows/release.yml 的 publish-release 步骤用 sed 渲染，
  占位符写法是双花括号包住的名字：TAG（本次 tag）、IMAGE（镜像名，已转小写）、
  REPO_URL（仓库地址）。渲染结果后面会自动追加 GitHub 生成的 "What's Changed"
  提交列表，所以本文件里不要再手写变更条目。
-->

> 本仓库是 [hkfires/EmbyProxy](https://github.com/hkfires/EmbyProxy) 的 **AI 二创项目**，不是上游官方发布。
> 与上游的差异见 [README 的差异表]({{REPO_URL}}#与上游的差异)。

## 镜像

```
{{IMAGE}}:{{TAG}}
{{IMAGE}}:latest
```

平台：`linux/amd64`、`linux/arm64`。包是公开的，匿名可直接拉取：

```bash
docker pull {{IMAGE}}:{{TAG}}
```

## 二进制

7 个平台压缩包（Linux x64 / x86 / arm64 / armv7、Windows x64 / x86 / arm64），
解包后是平铺的二进制 + `.env.example`；`sha256sums.txt` 用于校验。

```bash
tar -xzf embyproxy-linux-x64.tar.gz
mv embyproxy-linux-x64 embyproxy
mv .env.example .env            # 填好 ADMIN_TOKEN 再启动
./embyproxy --version
```

## 怎么部署

- 一键起：`cp .env.example .env && docker compose up -d`（见 [README]({{REPO_URL}}#部署方式一docker-compose推荐)）
- 不想用 compose：README 里有等价的 `docker run`（`--read-only` + 非 root + sysctls 全套参数）
- 裸机二进制：见 [部署方式三]({{REPO_URL}}#部署方式三直接跑二进制)

## 本次变更

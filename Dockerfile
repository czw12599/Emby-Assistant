# 基础镜像默认走 DaoCloud 国内直连（镜像 Docker Hub），不依赖 Docker 守护进程的镜像源配置；
# GitHub Actions 构建时通过 build-arg 传官方源 BASE_IMAGE=python:3.12-slim
# （2026-12-24 实测构建机连不上 daocloud，构建直接超时失败）
ARG BASE_IMAGE=docker.m.daocloud.io/library/python:3.12-slim
# Metatube 番号刮削引擎（官方镜像），只取二进制内置进本镜像，
# 容器内由面板以子进程方式在本机端口拉起，不用再单独跑一个容器。
# GitHub Actions 构建时可通过 build-arg 换镜像源。
ARG METATUBE_IMAGE=ghcr.io/metatube-community/metatube-server:latest
FROM ${METATUBE_IMAGE} AS metatube
FROM ${BASE_IMAGE}

ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_INDEX_URL=https://pypi.tuna.tsinghua.edu.cn/simple \
    PLAYWRIGHT_DOWNLOAD_HOST=https://cdn.npmmirror.com/binaries/playwright \
    PLAYWRIGHT_BROWSERS_PATH=/ms-playwright

WORKDIR /app

# Debian 软件源换清华镜像（playwright install --with-deps 装系统依赖时也走这里）
# 中文字体：保证扫码截图、页面截图里的中文正常显示
# libatomic1：Playwright 驱动（node 二进制）启动必需，slim 镜像默认没有，
# 不先装它 playwright install 自己都跑不起来
RUN sed -i 's|deb.debian.org|mirrors.tuna.tsinghua.edu.cn|g; s|security.debian.org|mirrors.tuna.tsinghua.edu.cn|g' \
        /etc/apt/sources.list.d/debian.sources 2>/dev/null || true; \
    sed -i 's|deb.debian.org|mirrors.tuna.tsinghua.edu.cn|g; s|security.debian.org|mirrors.tuna.tsinghua.edu.cn|g' \
        /etc/apt/sources.list 2>/dev/null || true; \
    apt-get update \
    && apt-get install -y --no-install-recommends fonts-noto-cjk libatomic1 \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
# playwright install --with-deps 会一并装好 Chromium 及其系统依赖
RUN pip install -r requirements.txt \
    && playwright install --with-deps chromium

COPY app ./app
COPY --from=metatube /metatube-server /usr/local/bin/metatube-server

# 登录 profile 与调试截图保存在数据卷 /data 里。
# /strm 不声明 VOLUME：STRM 目录由用户按需挂载（可多个、路径任意），
# 声明了会在未挂载 /strm 时自动生成空匿名卷。
VOLUME ["/data"]

EXPOSE 7280 8080

CMD ["sh", "-c", "exec uvicorn app.main:app --host 0.0.0.0 --port ${PORT:-7280}"]

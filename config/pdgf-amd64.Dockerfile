FROM eclipse-temurin:8-jre-jammy

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
       libx11-6 libxext6 libxrender1 libxtst6 libxi6 libxt6 libxrandr2 \
       libxinerama1 libxcursor1 libxxf86vm1 libgl1 libglu1-mesa \
       libfreetype6 libfontconfig1 libsm6 libice6 \
    && rm -rf /var/lib/apt/lists/*

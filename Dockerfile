FROM astrocrpublic.azurecr.io/runtime:3.0-7

USER root

# Install dependencies and chromium + chromedriver
RUN apt-get update && apt-get install -y chromium chromium-driver


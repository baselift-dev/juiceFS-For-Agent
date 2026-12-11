---
name: Bug Report
about: Report a bug encountered while operating JuiceFS
labels: kind/bug
---

<!--
Please use this template while reporting a bug and provide as much info as possible. Not doing so may result in your bug not being addressed in a timely manner. Thanks!
-->

**What happened**:

**What you expected to happen**:

**How to reproduce it (as minimally and precisely as possible)**:

**Anything else we need to know?**

**Environment**:

- JuiceFS version (use `juicefs --version`) or Hadoop Java SDK version:
- Mount command and whether `--profile=workload-optimized` is enabled:
- Cloud provider or hardware configuration running JuiceFS:
- OS (e.g `cat /etc/os-release`):
- Kernel (e.g. `uname -a`):
- Object storage (cloud provider and region, or self maintained):
- Metadata engine info (version, cloud provider managed or self maintained):
- Network connectivity (JuiceFS to metadata engine, JuiceFS to object storage):
- For local-exec issues: local storage type, `drain.json`, and whether the
  local-exec directory was preserved:
- For suspected data loss: remote read-only remount result and `fsck --repair`
  output, with credentials removed:
- Others:

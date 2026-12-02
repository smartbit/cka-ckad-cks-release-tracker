# Historical exam dates CKA, CKAD & CKS

Helps prepare for a Kubernetes exam by estimating when an exam will switch to a new Kubernetes version.

Current exam versions can be found in [FAQ CKA, CKAD & CKS](https://docs.linuxfoundation.org/tc-docs/certification/faq-cka-ckad-cks#what-application-version-is-running-in-the-exam-environment)

### [CKA](https://training.linuxfoundation.org/certification/certified-kubernetes-administrator-cka/)

| K8s  | K8s GA      | CKA Switch  | Day  | Days |
|:-----|:------------|:------------|:----:|:----:|
| 1.38 | ~2026-12-16 | ~2027-02-23 | ~Tue |  ~69 |
| 1.37 | 2026-08-26  | 2026-10-15  | Thu  |   50 |
| 1.36 | 2026-04-22  | skipped     |      |    — |
| 1.35 | 2025-12-17  | 2026-03-03  | Tue  |   76 |
| 1.34 | 2025-08-27* | 2025-10-28  | Tue  |   62 |
| 1.33 | 2025-04-23* | 2025-07-03  | Thu  |   71 |
| 1.32 | 2024-12-11* | 2025-02-17 ¹| Mon  |   68 |
| 1.31 | 2024-08-13* | 2024-10-01  | Tue  |   49 |

~ Predicted: K8s GA + 69d avg (v1.32–v1.35), nearest Tue<br>
¹ v1.31 → v1.32: Added: Helm & Kustomize, CRDs & operators, extension interfaces (CNI, CSI, CRI), Gateway API, Network Policies, workload autoscaling, Pod admission. Removed: etcd backup and restore, choosing a CNI plugin, host networking. [v1.31 curriculum](https://github.com/cncf/curriculum/blob/main/old-versions/CKA_Curriculum_v1.31.pdf) · [v1.32 curriculum](https://github.com/cncf/curriculum/blob/main/old-versions/CKA_Curriculum_v1.32.pdf)

### [CKAD](https://training.linuxfoundation.org/certification/certified-kubernetes-application-developer-ckad/)

| K8s  | K8s GA      | CKAD Switch | Day  | Days |
|:-----|:------------|:------------|:----:|:----:|
| 1.38 | ~2026-12-16 | ~2027-02-17 | ~Wed |  ~63 |
| 1.37 | 2026-08-26  | 2026-10-01  | Thu  |   36 |
| 1.36 | 2026-04-22  | skipped     |      |    — |
| 1.35 | 2025-12-17  | 2026-02-25  | Wed  |   70 |
| 1.34 | 2025-08-27* | 2025-10-20  | Mon  |   54 |
| 1.33 | 2025-04-23* | 2025-06-18 ²| Wed  |   56 |
| 1.32 | 2024-12-11* | 2025-02-18 ³⁴| Tue  |   69 |
| 1.31 | 2024-08-13* | 2024-10-15  | Tue  |   63 |

~ Predicted: K8s GA + 62d avg (v1.32–v1.35), nearest Wed<br>
² v1.32 → v1.33: fixed typo: Ku~~z~~stomize<br>
³ v1.31 → v1.32: no topic changes, sections reordered; typos introduced: Kustomize -> Kuztomize, deprecations -> depreciations<br>
⁴ v1.32 curriculum revised 2025-05-19: fixed minor typos: De~~velo~~ployment. Understand~~ing~~ requests, limits, and quotas. Understand Application -> Understand Application Security.

### [CKS](https://training.linuxfoundation.org/certification/certified-kubernetes-security-specialist/)

| K8s  | K8s GA      | CKS Switch  | Day  | Days |
|:-----|:------------|:------------|:----:|:----:|
| 1.38 | ~2026-12-16 | ~2027-02-23 | ~Tue |  ~69 |
| 1.37 | 2026-08-26  | 2026-11-03  | Tue  |   69 |
| 1.36 | 2026-04-22  | skipped     |      |    — |
| 1.35 | 2025-12-17  | ~2026-05-28 ⁵| ~Thu | ~162 |
| 1.34 | 2025-08-27* | 2025-10-30  | Thu  |   64 |
| 1.33 | 2025-04-23* | 2025-07-03 ⁶| Thu  |   71 |
| 1.32 | 2024-12-11* | 2025-02-25 ⁷| Tue  |   76 |
| 1.31 | 2024-08-13* | 2024-10-15  | Tue  |   63 |

~ Predicted: K8s GA + 68d avg (v1.31–v1.34), nearest Tue<br>
⁵ v1.35 switch date estimated via [FAQ CKA, CKAD & CKS](https://docs.linuxfoundation.org/tc-docs/certification/faq-cka-ckad-cks#what-application-version-is-running-in-the-exam-environment): still v1.34 on 2026-05-27 (Wayback Machine), v1.35 by 2026-07-04<br>
⁶ v1.32 → v1.33: no topic changes beyond the 2025-04-08 v1.32 revision (Istio)<br>
⁷ v1.32 curriculum revised 2025-04-08: Added *Istio* to: Implement Pod-to-Pod encryption (Cilium, Istio)

\* EOL (end of life)

<!-- footer -->
[![Last updated](https://img.shields.io/github/last-commit/smartbit/cka-ckad-cks-release-tracker?style=for-the-badge&label=updated)](../../commits/main)
[![Tests](https://img.shields.io/github/actions/workflow/status/smartbit/cka-ckad-cks-release-tracker/daily.yml?branch=main&style=for-the-badge&logo=github&label=Tests)](../../actions/workflows/daily.yml)
[![Python](https://img.shields.io/badge/python-3.9+-3776AB?style=for-the-badge&logo=python&logoColor=white)](https://www.python.org)
[![License](https://img.shields.io/github/license/smartbit/cka-ckad-cks-release-tracker?style=for-the-badge)](LICENSE)
[![GitHub stars](https://img.shields.io/github/stars/smartbit/cka-ckad-cks-release-tracker?style=for-the-badge&logo=github&color=181717)](../..)

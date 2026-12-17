# Security Policy

## Supported Versions

Security fixes are provided for the latest release only. Before reporting an
issue, please check that it reproduces on the
[latest release](https://github.com/google/migration-planner/releases/latest)
or on the `main` branch.

| Version                           | Supported |
| --------------------------------- | --------- |
| Latest release (currently v4.3.x) | Yes       |
| Earlier releases                  | No        |

## Reporting a Vulnerability

**Do not report security vulnerabilities through public GitHub issues,
discussions, or pull requests.**

Report vulnerabilities privately through either of these channels:

*   **GitHub private vulnerability reporting:** on the repository's
    **Security** tab, click **Report a vulnerability**
    (<https://github.com/google/migration-planner/security/advisories/new>).
*   **Google's vulnerability reporting form:** <https://g.co/vulnz>.

To help us triage your report, please include:

*   the release tag or commit SHA, operating system, and Python version;
*   the affected planner (Exchange Online, Files, or Teams & Chat) and scan
    mode;
*   a description of the vulnerability and its potential impact;
*   steps to reproduce or a proof of concept.

Do not include real tenant data in your report, such as tenant or client IDs,
client secrets, certificates or private keys, access tokens, user names, email
addresses, site URLs, or unredacted log files and reports. Use placeholder
values such as `contoso.onmicrosoft.com` instead.

For valid reports, we coordinate the fix and disclosure on GitHub, including
through a GitHub Security Advisory when necessary.

## Scope

*   This project is not eligible for the
    [Google Open Source Software Vulnerability Rewards Program](https://bughunters.google.com/open-source-security).
    We welcome and review security reports, but they are not eligible for a
    reward.
*   Report vulnerabilities in Microsoft 365 services (including Microsoft Entra
    ID, Microsoft Graph, Exchange Online, and SharePoint Online) to the
    [Microsoft Security Response Center](https://msrc.microsoft.com/), and
    vulnerabilities in third-party dependencies to their maintainers.

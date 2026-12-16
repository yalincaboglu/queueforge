# QueueForge working agreements

- Read PROJECT_SPEC.md and the requested ticket before editing. Plan, make small changes, run relevant tests, review the diff and stop at the ticket boundary. Never advance automatically.
- Write code, names and repository documentation in English. Explain work to the user in Turkish.
- Apply SOLID and Clean Code pragmatically. Keep common free of application logic and Spring. Verify compatibility, pin stable dependencies and use Java 21 with the Maven Wrapper.
- Keep services local until authentication is in place. Protect data consistency. Never commit secrets or log sensitive payloads.
- Run ./mvnw.cmd verify on Windows or ./mvnw verify on Unix. Never hide integration failures with mocks, skipped tests or weaker assertions.
- Report changed files, actual command outcomes, blockers, trade-offs, manual checks and an English commit suggestion. Document only implemented behavior.
- Preserve user changes. Get explicit approval before committing, pushing, resetting, deleting files, performing destructive migrations, using real credentials or deploying externally.

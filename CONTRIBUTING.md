# Contributing

1. Install JDK 21 and make sure `java -version` reports version 21.
2. Make the change and add a test for the affected behavior.
3. Run `.\mvnw.cmd -B verify` in Windows PowerShell or `bash mvnw -B verify` on Linux or macOS.
4. Run `java -jar target/streaminfer.jar demo` to smoke-test the packaged application.
5. Open a pull request. Commit messages use `feat:`, `fix:`, `docs:`, `test:`,
   `refactor:` or `chore:`.

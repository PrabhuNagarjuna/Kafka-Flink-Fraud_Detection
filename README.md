# Simple Spring Boot Web Application

This is a basic starter Spring Boot application that demonstrates a simple web endpoint. It is built with Gradle and Java 17.

## 1. Prerequisites

Before you begin, ensure you have the following installed on your system:

*   **Java Development Kit (JDK) 17 or later:** You can download it from [Oracle](https://www.oracle.com/java/technologies/downloads/) or use an open-source distribution like [OpenJDK](https://adoptium.net/).
*   **Gradle 8.7 or later (Optional but Recommended):** While the Gradle Wrapper (`gradlew`) handles the build process without a local installation, having Gradle installed can be useful for initializing the wrapper itself. You can install it from the [official Gradle website](https://gradle.org/install/).
*   **An IDE (Optional):** An Integrated Development Environment like IntelliJ IDEA or VS Code can make development easier, but it is not required to run the project.

---

## 2. Building the Project

The project includes a Gradle Wrapper, which is the recommended way to build and run the application. This ensures that a consistent version of Gradle is used, making the build process reliable.

1.  **Open a terminal** (like PowerShell, Command Prompt, or Git Bash).
2.  **Navigate to the project's root directory:**
    ```sh
    cd C:\Users\Admin\IdeaProjects\Kafka-Flink-Fraud_Detection
    ```
3.  **Run the build command:**
    *   On **Windows**:
        ```sh
        .\gradlew.bat build
        ```
    *   On **macOS or Linux**:
        ```sh
        ./gradlew build
        ```

This command will compile all the Java code, run any automated tests, and package the application into a `.jar` file located in the `build/libs` directory. The first time you run this, it may take a minute to download the specific version of Gradle defined in the project.

---

## 3. Running the Application

Once the project is built successfully, you can run it using the `bootRun` task provided by the Spring Boot plugin for Gradle.

1.  **Make sure you are in the project's root directory** in your terminal.
2.  **Run the application:**
    *   On **Windows**:
        ```sh
        .\gradlew.bat bootRun
        ```
    *   On **macOS or Linux**:
        ```sh
        ./gradlew bootRun
        ```

You will see log output from Spring Boot. When the application is ready, you will see a message similar to `Started MainApplication in ... seconds`. The application is now running and listening for requests on port `8080`.

---

## 4. Testing the Application

There are two primary ways to test this application:

### Automated Tests

The project includes a test file that checks if the application starts correctly and if the web endpoint returns the expected message.

1.  **Run the test command** in your terminal from the project root:
    *   On **Windows**:
        ```sh
        .\gradlew.bat test
        ```
    *   On **macOS or Linux**:
        ```sh
        ./gradlew test
        ```
2.  If all tests pass, you will see a `BUILD SUCCESSFUL` message.

### Manual Testing (End-to-End)

This method verifies that the application is running and accessible from an external client, like your web browser.

1.  **Ensure the application is running** (using the `bootRun` command from Step 3).
2.  **Open your web browser.**
3.  **Navigate to the following URL:**
    ```
    http://localhost:8080
    ```
4.  You should see the message **"Hello from MainApplication!"** displayed in your browser. This confirms that the application is working from end to end.

To stop the running application, go back to the terminal where it is running and press `Ctrl + C`.

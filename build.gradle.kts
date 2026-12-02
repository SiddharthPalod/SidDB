plugins {
    java
    application
}

group = "com.siddb"
version = "0.1.0"

java {
    sourceCompatibility = JavaVersion.VERSION_11
    targetCompatibility = JavaVersion.VERSION_11
}

sourceSets {
    main {
        java {
            setSrcDirs(listOf("src"))
        }
    }
    test {
        java {
            setSrcDirs(listOf("test"))
        }
    }
}

application {
    mainClass.set("cli.SidDBCli")
}

tasks.jar {
    archiveBaseName.set("siddb")
    archiveVersion.set("")
    manifest {
        attributes(
            "Main-Class" to "cli.SidDBCli",
            "Implementation-Title" to "SidDB",
            "Implementation-Version" to project.version
        )
    }
}

tasks.register<JavaExec>("runRegressionTests") {
    group = "verification"
    description = "Runs SidDB's 16-suite TestRunner"
    dependsOn(tasks.testClasses)
    classpath = sourceSets["test"].runtimeClasspath
    mainClass.set("test.TestRunner")
}

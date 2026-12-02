import org.gradle.testing.jacoco.tasks.JacocoReport

plugins {
    base
}

subprojects {
    apply(plugin = "java")
    if (name in setOf("raft-core", "storage", "checker")) {
        apply(plugin = "jacoco")
        tasks.withType<Test>().configureEach {
            finalizedBy("jacocoTestReport")
        }
        tasks.withType<JacocoReport>().configureEach {
            reports {
                csv.required.set(true)
                html.required.set(true)
                xml.required.set(true)
            }
        }
    }

    repositories {
        mavenCentral()
    }

    extensions.configure<JavaPluginExtension> {
        toolchain {
            languageVersion.set(JavaLanguageVersion.of(17))
        }
    }

    tasks.withType<Test>().configureEach {
        useJUnitPlatform()
    }

    dependencies {
        add("testImplementation", "org.junit.jupiter:junit-jupiter:5.11.4")
        add("testRuntimeOnly", "org.junit.jupiter:junit-jupiter-engine:5.11.4")
        add("testRuntimeOnly", "org.junit.platform:junit-platform-launcher")
    }
}

plugins {
    application
    id("me.champeau.jmh") version "0.7.2"
}

dependencies {
    implementation(project(":server"))
    implementation(project(":storage"))
    implementation(project(":statemachine"))
    implementation("com.fasterxml.jackson.core:jackson-databind:2.18.2")
    jmh(project(":raft-core"))
    jmh(project(":storage"))
    jmh(project(":statemachine"))
}

application {
    mainClass.set("io.raftkv.bench.BenchmarkRunner")
}

jmh {
    jmhVersion.set("1.37")
    warmupIterations.set(6)
    warmup.set("5s")
    iterations.set(5)
    fork.set(1)
    timeOnIteration.set("5s")
    resultFormat.set("JSON")
    resultsFile.set(layout.buildDirectory.file("reports/jmh/results.json"))
}

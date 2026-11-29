dependencies {
    implementation(project(":raft-core"))
    implementation(project(":checker"))
    implementation(project(":statemachine"))
}

tasks.test {
    systemProperty(
        "raftkv.simulationSeeds",
        providers.gradleProperty("simulationSeeds").orElse("500").get()
    )
}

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
    systemProperty(
        "raftkv.simulationMutation",
        providers.gradleProperty("simulationMutation").orElse("none").get()
    )
    systemProperty(
        "raftkv.simulationSeedStart",
        providers.gradleProperty("simulationSeedStart").orElse("1").get()
    )
}

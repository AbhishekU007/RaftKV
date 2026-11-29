dependencies {
    implementation(project(":raft-core"))
}

tasks.test {
    systemProperty(
        "raftkv.simulationSeeds",
        providers.gradleProperty("simulationSeeds").orElse("500").get()
    )
}

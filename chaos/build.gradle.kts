plugins {
    application
}

dependencies {
    implementation(project(":checker"))
    implementation(project(":server"))
}

application {
    mainClass.set("io.raftkv.chaos.ChaosHarness")
}

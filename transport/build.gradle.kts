dependencies {
    implementation(project(":raft-core"))
    implementation("io.grpc:grpc-api:1.70.0")
    implementation("io.grpc:grpc-stub:1.70.0")
    implementation("io.grpc:grpc-netty-shaded:1.70.0")
}

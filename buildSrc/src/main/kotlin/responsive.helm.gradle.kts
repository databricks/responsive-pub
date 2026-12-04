/*
 * Copyright 2024 Responsive Computing, Inc.
 *
 * This source code is licensed under the Responsive Business Source License Agreement v1.0
 * available at:
 *
 * https://www.responsive.dev/legal/responsive-bsl-10
 *
 * This software requires a valid Commercial License Key for production use. Trial and commercial
 * licenses can be obtained at https://www.responsive.dev
 */

import org.gradle.api.tasks.Exec
import org.gradle.kotlin.dsl.register

class HelmPlugin : Plugin<Project> {
    override fun apply(project: Project) {
        val version = project.version

        project.tasks.register("makeHelmDir", Exec::class) {
            commandLine("mkdir", "-p", project.buildDir.getPath() + "/helm")
        }

        project.tasks.register("packageHelm", Exec::class) {
            dependsOn("makeHelmDir")
            workingDir(project.buildDir.getPath() + "/helm")
            commandLine(
                    "helm",
                    "package",
                    "--app-version",
                    version,
                    "--version",
                    version,
                    project.projectDir.getPath() + "/src/main/helm/"
            )
        }
    }
}

apply<HelmPlugin>()
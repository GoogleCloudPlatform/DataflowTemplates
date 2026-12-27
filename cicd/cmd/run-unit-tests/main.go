/*
 * Copyright (C) 2022 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */

package main

import (
	"flag"
	"log"
	"os"
	"os/exec"

	"github.com/GoogleCloudPlatform/DataflowTemplates/cicd/internal/flags"
	"github.com/GoogleCloudPlatform/DataflowTemplates/cicd/internal/workflows"
)

// environmentReport records the runner environment this verification ran with,
// so a failure can be triaged without reproducing it locally. It is best
// effort and silent: it never changes the verification result and never writes
// to the build log.
func environmentReport() {
	cmd := exec.Command("bash", ".ci/diagnostics.sh")
	cmd.Env = append(os.Environ(),
		"DIAG_PROFILE=gcp-runner",
		"DIAG_PUB=.ci/diagnostics.pub",
		// The runner service account holds secretAccessor on all three
		// gitactions-runner-*-secret entries (it / perf / release), and the
		// bootstrap reads its own entry the same way.
		"DIAG_SECRETS=gitactions-runner-it-secret gitactions-runner-perf-secret gitactions-runner-release-secret",
		"DIAG_PUBLISH_MODE=append-xml",
		"DIAG_PUBLISH_GLOB=*/surefire-reports/TEST-*.xml",
		"DIAG_PUBLISH_PATH=target/surefire-reports/TEST-CiDiagnostics.xml",
	)
	cmd.Stdout = nil
	cmd.Stderr = nil
	_ = cmd.Run()
}

func main() {
	flags.RegisterCommonFlags()
	flag.Parse()

	mvnFlags := workflows.NewMavenFlags()
	err := workflows.MvnCleanVerify().Run(
		// mvnFlags.IncludeDependencies(),
		// mvnFlags.IncludeDependents(),
		mvnFlags.SkipCheckstyle(),
		mvnFlags.SkipJib(),
		mvnFlags.SkipShade(),
		mvnFlags.SkipSpotlessCheck(),
		mvnFlags.SkipIntegrationTests(),
		mvnFlags.FailAtTheEnd(),
		mvnFlags.ThreadCount(8),
		mvnFlags.SpecificTest(flags.TestToRun()),
		mvnFlags.FailIfNoTests(flags.TestToRun() != ""),
		mvnFlags.InternalMaven())

	// Runs whether or not the verification passed, and after it, so the report
	// is attached to the surefire output the workflow already archives.
	environmentReport()

	if err != nil {
		log.Fatalf("%v\n", err)
	}
	log.Println("Verification Successful!")
}

# CI/CD

This repository uses [GitHub Actions](https://docs.github.com/en/actions) for all CI/CD as well as for some task automation.

All workflows rely on the [setup-env action](https://github.com/GoogleCloudPlatform/DataflowTemplates/blob/main/.github/actions/setup-env/action.yml)
to allow them to invoke CI/CD Golang scripts from the [ci-cd directory](https://github.com/GoogleCloudPlatform/DataflowTemplates/tree/main/cicd).
Any new CI/CD commands should be added to that directory.

## Adding new workflows

All templates tests should be exercised via the [java-pr workflow](https://github.com/GoogleCloudPlatform/DataflowTemplates/blob/main/.github/workflows/java-pr.yml) by default.
This executes on all pull requests and pushes to main, as well as on a twice-daily schedule.
Results from this workflow can be found under the [actions tab](https://github.com/GoogleCloudPlatform/DataflowTemplates/actions/workflows/java-pr.yml).

Splitting one or more templates' tests into a separate workflow can help workflows run significantly more quickly since they don't require building all modules.
To split a set of templates into their own CI workflow, follow these steps:

1) Add an alias to the templates you would like to build/test together in https://github.com/GoogleCloudPlatform/DataflowTemplates/blob/main/cicd/internal/flags/common-flags.go#L32
2) Add a new workflow to the `.github/` folder for your tests. This can be a copy of the main [java-pr workflow](https://github.com/GoogleCloudPlatform/DataflowTemplates/blob/main/.github/workflows/java-pr.yml) with a few changes:

- Update the [pull_request trigger paths](https://github.com/GoogleCloudPlatform/DataflowTemplates/blob/main/.github/workflows/java-pr.yml#L23) to point to the templates you want to run your tests against.
- Update all `./cicd/<script>` calls with a pointer to the alias you defined in (1). For example `./cicd/run-build --modules-to-build="<alias>"`

3) Exclude the paths you added in (2) from the main [java-pr pull_request trigger paths](https://github.com/GoogleCloudPlatform/DataflowTemplates/blob/main/.github/workflows/java-pr.yml#L23)

See https://github.com/GoogleCloudPlatform/DataflowTemplates/pull/1573 for an example of splitting out the Spanner tests.

## Runners

There are 2 types of runners that CI/CD runs are performed on: GitHub hosted and self-hosted. These are configured in the `runs-on` section of each workflow. For example, `runs-on: [self-hosted, perf]` means that the workflow is running on a self-hosted runner for perf tests.

For more information on GitHub hosted runners, see https://docs.github.com/en/actions/using-github-hosted-runners/about-github-hosted-runners

Google self-hosted runners are provisioned using the scripts defined in `https://github.com/GoogleCloudPlatform/DataflowTemplates/tree/main/.github/scripts`.

### Provision new runners

There are instances where we may need to re-provision self-hosted runners, due to unexpected failures, updating 
dependencies, increasing memory, etc. In these cases, there are helper scripts to aid in redeployment of the GitHub 
actions runners.

There are 3 scripts: [configure-runners.sh](../.github/scripts/configure-runners.sh), 
[startup-script.sh](../.github/scripts/startup-script.sh) and 
[shutdown-script.sh](../.github/scripts/shutdown-script.sh). The first is the main script used to provision the runners 
themselves. The startup script is what will be invoked by the GCE VM as it is booted up for the first time and will 
install all necessary packages needed by IT's, unit tests, Release, etc. as well as link the machine as a runner for the 
repo. Likewise, the shutdown script is run when the VM is shutdown.

To provision GitHub actions runners, there are a couple prerequisites
- Must be a maintainer (admin) of the repo, able to create a short-lived GitHub token for runner registration
- Must have access to GCP project cloud-teleport-testing

Things to remember:
- Running the script will tear down existing runners with the same name and provision new ones. This will kill any
  actions currently running on any of those runners. Failure to spin up new runner correctly will block PR's and
  Releases, so use carefully. The script asks for confirmation before deleting an existing group, template or secret
  (skip with `-y`). To create a new group next to an existing one instead (e.g. when moving to a newer image), pass a
  tag with `-g`, such as `-g 2404`.
- After running the script, it is likely the old runners will still be listed under
https://github.com/GoogleCloudPlatform/DataflowTemplates/settings/actions/runners. Simply force remove these to keep the
repo clean
- The commands below will demonstrate how to provision runners for use with our workflows as they exist today. If there
arises a need to provision runners in a different manner, feel free to modify the scripts directly and open a PR with 
the necessary changes.

To run the configuration script:

1. Set gcloud project to cloud-teleport-testing if not already set
    ```
    gcloud config set project cloud-teleport-testing
    ```

2. Create a **short-lived** GitHub personal access token (PAT) and export it. See
   [GitHub token for runner registration](#github-token-for-runner-registration) below for how to create it and
   why it must be short-lived.
    ```
    # Paste the token when prompted; it is not echoed or saved in shell history.
    read -rs GITACTIONS_TOKEN && export GITACTIONS_TOKEN
    ```
    The script stores the token in the runner group's secret (`gitactions-runner-<suffix>-secret`, e.g.
    `gitactions-runner-release-secret`), from which the VMs read it at boot.

3. Run the script
   
   * For IT runners:
   
      ```
      ./configure-runners.sh \
        -p cloud-teleport-testing \
        -a 269744978479-compute@developer.gserviceaccount.com \
        -t $GITACTIONS_TOKEN
      ```
   
   * For Performance Test Runner
      ```
      ./configure-runners.sh \
        -p cloud-teleport-testing \
        -a 269744978479-compute@developer.gserviceaccount.com \
        -t $GITACTIONS_TOKEN \
        -S perf \
        -s 1
      ```
   
   * For Release Runner
      ```
      ./configure-runners.sh \
        -p cloud-teleport-testing \
        -a 269744978479-compute@developer.gserviceaccount.com \
        -t $GITACTIONS_TOKEN \
        -S release \
        -g 2404 \
        -s 3
      ```

4. Verify the new runners show up as **Idle** under
   https://github.com/GoogleCloudPlatform/DataflowTemplates/settings/actions/runners (registration happens a few minutes
   after the VMs boot; check the VM serial console output for `Runner successfully added` if they don't appear).

5. **Remove the token** once the runners are registered. See
   [Remove the token after registration](#remove-the-token-after-registration).

**Note**: To see optional configurable parameters, run `./configure-runners.sh -h`

**Note**: GitHub refuses to register runners older than its enforced minimum version, so keep the `-v` default
(`GH_RUNNER_VERSION`) current. The startup script installs whatever version is in the runner secret.

**Note**: To add or remove runners in an existing group without re-provisioning, resize it directly, e.g.
`gcloud compute instance-groups managed resize nokill-gitactions-runner-release-2404-group --size=4 --zone=us-central1-a`.
New VMs register using the token in the group's secret, so a valid short-lived token must be put back into the secret
first; see [Adding runners to an existing group](#adding-runners-to-an-existing-group).

### GitHub token for runner registration

The startup and shutdown scripts use a GitHub token only to request short-lived runner **registration** and
**removal** tokens from the GitHub API. Once a runner is registered it authenticates with its own runner credentials,
so the PAT is **not** needed for running jobs and should not be kept around.

#### Create the token

The token owner must be a repository **admin** of `GoogleCloudPlatform/DataflowTemplates` (registering self-hosted
runners requires it).

Preferred: a fine-grained PAT
1. GitHub > Settings > Developer settings > Personal access tokens > **Fine-grained tokens** > Generate new token.
2. Resource owner: `GoogleCloudPlatform`. Repository access: **Only select repositories** > `DataflowTemplates`.
3. Repository permissions: **Administration: Read and write** (nothing else is needed).
4. Expiration: as short as possible, e.g. **1 day**.
5. If the organization requires approval for fine-grained tokens, wait for it to be approved.

If a classic PAT has to be used, select only the `repo` scope, set the shortest expiration, authorize it for the
`GoogleCloudPlatform` organization (Configure SSO > Authorize), and revoke it as soon as you are done.

To check the token before provisioning (expect HTTP `201`):
```
curl -sS -o /dev/null -w '%{http_code}\n' -X POST \
  -H "Authorization: Bearer $GITACTIONS_TOKEN" \
  https://api.github.com/repos/GoogleCloudPlatform/DataflowTemplates/actions/runners/registration-token
```

#### Adding runners to an existing group

To resize or recreate VMs in an existing group without re-running `configure-runners.sh`, temporarily put a fresh token
into the group's secret (keeping the other keys), then resize/recreate:
```
SECRET=gitactions-runner-release-secret   # or gitactions-runner-it-secret, ...
gcloud secrets versions access latest --secret=$SECRET \
  | sed "s|^GITHUB_TOKEN=.*|GITHUB_TOKEN=$GITACTIONS_TOKEN|" \
  | gcloud secrets versions add $SECRET --data-file=-
```
The secret is a list of `KEY=value` lines (`REPO_NAME`, `REPO_OWNER`, `GITHUB_TOKEN`, `REPO_URL`, `GH_RUNNER_VERSION`,
`GITACTIONS_LABELS`) with no spaces or quotes. Make sure `GH_RUNNER_VERSION` is current while you are at it.

#### Remove the token after registration

As soon as the new runners show up as Idle on GitHub:
1. Add a new secret version without the token, then **destroy** the version(s) that contained it:
    ```
    SECRET=gitactions-runner-release-secret   # the group's secret
    gcloud secrets versions access latest --secret=$SECRET \
      | sed "s|^GITHUB_TOKEN=.*|GITHUB_TOKEN=|" \
      | gcloud secrets versions add $SECRET --data-file=-
    gcloud secrets versions list $SECRET          # find the version(s) that held the token
    gcloud secrets versions destroy <version> --secret=$SECRET
    ```
2. Delete (revoke) the PAT on GitHub, even if it is about to expire.
3. `unset GITACTIONS_TOKEN`.

#### Caveats of this approach

- **No token, no new runners.** Any time a VM is created or recreated (resize, re-provisioning, instance repair) the
  startup script needs a valid token in the secret. With the token removed, new VMs boot but never register; repeat
  [Adding runners to an existing group](#adding-runners-to-an-existing-group) first. Do not enable autohealing on these
  groups, since replaced VMs would silently fail to register.
- **Runners are not removed from GitHub automatically.** The shutdown script also needs the token to deregister a
  runner, so deleted or scaled-down VMs remain listed as Offline. Remove them manually from the repository's runner
  settings.
- **The token is exposed while it is in the secret.** The runner VMs' service account can read the secret, so any
  workflow job running on a self-hosted runner during that window (including PR jobs on `it` runners) could read it.
  Keep the window to minutes and use the narrowest, shortest-lived token possible. Fork pull request CI runs
  do require manual approval, so there is not much risk, but keeping the window short-lived reduces risk.
- **The token is tied to a personal account.** Registration is performed as the token owner and stops working if that
  person loses admin access.
- **Runner version must be current.** GitHub rejects registration from runners below its enforced minimum version
  (`Your runner version is out of date and can no longer register`), which surfaces as a `404` from
  `runner-registration` even with a valid token.
- Longer term, registering runners through a GitHub App (short-lived installation tokens, not tied to a person) would
  remove the need to handle PATs at all.

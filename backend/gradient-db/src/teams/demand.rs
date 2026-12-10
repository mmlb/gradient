/*
 * SPDX-FileCopyrightText: 2026 Wavelens GmbH <info@wavelens.io>
 *
 * SPDX-License-Identifier: AGPL-3.0-only
 */

use super::workers::projects_granted_with_workers;
pub use gradient_api_types::TeamDemand;
use gradient_entity::dispatched_job::{Column as CDispatchedJob, Entity as EDispatchedJob};
use gradient_entity::evaluation::EvaluationStatus;
use gradient_types::*;
use sea_orm::sea_query::Query;
use sea_orm::{ColumnTrait, ConnectionTrait, DbErr, EntityTrait, QueryFilter, QuerySelect};
use std::collections::{BTreeMap, HashSet};

/// A queued build, its job ID and its worker requirements.
#[derive(Clone)]
pub struct QueuedBuild {
    pub job_id: String,
    pub project: ProjectId,
    pub architecture: String,
    pub required_features: Vec<String>,
}

async fn granting_projects(
    db: &impl ConnectionTrait,
    team: TeamId,
    projects: Option<&[ProjectId]>,
) -> Result<Vec<ProjectId>, DbErr> {
    Ok(projects_granted_with_workers(db, team)
        .await?
        .into_iter()
        .filter(|p| projects.is_none_or(|only| only.contains(p)))
        .collect())
}

async fn count_queued_builds(
    db: &impl ConnectionTrait,
    granting: &[ProjectId],
    queued: impl IntoIterator<Item = QueuedBuild>,
) -> Result<Vec<UnmetRequirement>, DbErr> {
    let queued: Vec<_> = queued
        .into_iter()
        .filter(|build| granting.contains(&build.project))
        .collect();
    let job_ids: Vec<_> = queued.iter().map(|build| build.job_id.clone()).collect();
    // A build can be assigned after the scheduler returns its queue.
    let assigned: HashSet<String> = crate::fetch_in_chunks(&job_ids, |chunk| async move {
        EDispatchedJob::find()
            .select_only()
            .column(CDispatchedJob::JobId)
            .filter(CDispatchedJob::JobId.is_in(chunk))
            .filter(CDispatchedJob::FinishedAt.is_null())
            .into_tuple::<String>()
            .all(db)
            .await
    })
    .await?
    .into_iter()
    .collect();

    let mut builds: BTreeMap<(String, Vec<String>), u32> = BTreeMap::new();
    for build in queued {
        if assigned.contains(&build.job_id) {
            continue;
        }
        let mut features = build.required_features;
        features.sort();
        *builds.entry((build.architecture, features)).or_default() += 1;
    }
    Ok(builds
        .into_iter()
        .map(
            |((architecture, required_features), build_count)| UnmetRequirement {
                architecture,
                required_features,
                build_count,
            },
        )
        .collect())
}

pub async fn team_demand(
    db: &impl ConnectionTrait,
    team: TeamId,
    projects: Option<&[ProjectId]>,
) -> Result<TeamDemand, DbErr> {
    team_demand_with_queue(db, team, projects, []).await
}

/// Like [`team_demand`], and also counts the queued builds of the projects that grant the team its workers.
pub async fn team_demand_with_queue(
    db: &impl ConnectionTrait,
    team: TeamId,
    projects: Option<&[ProjectId]>,
    queued: impl IntoIterator<Item = QueuedBuild>,
) -> Result<TeamDemand, DbErr> {
    let granting = granting_projects(db, team, projects).await?;
    if granting.is_empty() {
        return Ok(TeamDemand::default());
    }

    let queued_builds = count_queued_builds(db, &granting, queued).await?;

    let tasks = Query::select()
        .column(CTask::Id)
        .from(ETask::default())
        .and_where(CTask::Project.is_in(granting))
        .to_owned();
    let reasons = EEvaluation::find()
        .filter(CEvaluation::Status.eq(EvaluationStatus::Waiting))
        .filter(CEvaluation::Task.in_subquery(tasks))
        .all(db)
        .await?
        .into_iter()
        .filter_map(|e| e.waiting_reason.as_ref().and_then(WaitingReason::from_json));
    Ok(TeamDemand {
        queued_builds,
        ..aggregate(reasons)
    })
}

fn aggregate(reasons: impl IntoIterator<Item = WaitingReason>) -> TeamDemand {
    let mut demand = TeamDemand::default();
    let mut builds: BTreeMap<(String, Vec<String>), u32> = BTreeMap::new();
    for reason in reasons {
        match reason {
            WaitingReason::Workers { unmet, .. } => {
                for requirement in unmet {
                    let mut features = requirement.required_features;
                    features.sort();
                    *builds
                        .entry((requirement.architecture, features))
                        .or_default() += requirement.build_count;
                }
            }
            WaitingReason::EvalWorkers { capability, .. } => match capability {
                EvalCapability::Network => demand.network += 1,
                EvalCapability::Secrets => demand.secrets += 1,
                EvalCapability::Eval => demand.eval += 1,
                EvalCapability::Exec => {}
            },
            _ => {}
        }
    }
    demand.builds = builds
        .into_iter()
        .map(
            |((architecture, required_features), build_count)| UnmetRequirement {
                architecture,
                required_features,
                build_count,
            },
        )
        .collect();
    demand
}

#[cfg(test)]
mod tests {
    use super::*;
    use gradient_entity::dispatched_job::Model as MDispatchedJob;
    use gradient_fixtures::mock::mock_db;

    fn grant(project: ProjectId) -> MTeamProject {
        MTeamProject {
            project,
            includes_workers: true,
            ..Default::default()
        }
    }

    fn waiting(reason: WaitingReason) -> MEvaluation {
        MEvaluation {
            status: EvaluationStatus::Waiting,
            waiting_reason: Some(reason.to_json()),
            ..Default::default()
        }
    }

    fn unmet(architecture: &str, features: &[&str], build_count: u32) -> UnmetRequirement {
        UnmetRequirement {
            architecture: architecture.into(),
            required_features: features.iter().map(|f| f.to_string()).collect(),
            build_count,
        }
    }

    #[tokio::test]
    async fn counts_queued_builds_of_granting_projects_only() {
        let granted = ProjectId::now_v7();
        let other = ProjectId::now_v7();
        let queued = vec![
            QueuedBuild {
                job_id: "build:1".into(),
                project: granted,
                architecture: "x86_64-linux".into(),
                required_features: vec!["kvm".into(), "big".into()],
            },
            QueuedBuild {
                job_id: "build:2".into(),
                project: granted,
                architecture: "x86_64-linux".into(),
                required_features: vec!["big".into(), "kvm".into()],
            },
            QueuedBuild {
                job_id: "build:3".into(),
                project: granted,
                architecture: "aarch64-linux".into(),
                required_features: vec![],
            },
            QueuedBuild {
                job_id: "build:4".into(),
                project: other,
                architecture: "aarch64-linux".into(),
                required_features: vec![],
            },
        ];
        let db = mock_db()
            .append_query_results([Vec::<MDispatchedJob>::new()])
            .into_connection();

        assert_eq!(
            count_queued_builds(&db, &[granted], queued).await.unwrap(),
            vec![
                unmet("aarch64-linux", &[], 1),
                unmet("x86_64-linux", &["big", "kvm"], 2),
            ]
        );
    }

    #[tokio::test]
    async fn queued_demand_excludes_open_assignments_and_counts_requeued_builds() {
        use gradient_entity::build::BuildStatus;
        use gradient_fixtures::shape::{build_job_key, shape};

        let evaluation = EvaluationId::now_v7();
        let path = format!("/nix/store/{}-queued.drv", "1".repeat(32));
        let db = shape()
            .evaluation(evaluation)
            .derivation(&path)
            .build_status(BuildStatus::Queued)
            .job()
            .open_assignment()
            .by_worker("assigned-worker")
            .add_team_worker_with_team_grants_for_evaluation_projects("team-worker", &[evaluation])
            .into_database()
            .await;
        let project = db.project_of(evaluation).await;
        let team = db.rows::<ETeam>().await[0].id;
        let queued = vec![QueuedBuild {
            job_id: build_job_key(db.shared_build(&path).await.id),
            project,
            architecture: "x86_64-linux".into(),
            required_features: vec![],
        }];
        let connection = db.connection();

        let assigned = team_demand_with_queue(&connection, team, None, queued.clone())
            .await
            .unwrap();
        let assignment = db.open_assignment(&path).await.unwrap();
        crate::scheduling::assignment_record::abandon_open_assignment(&connection, assignment.id)
            .await
            .unwrap();
        let requeued = team_demand_with_queue(&connection, team, Some(&[project]), queued.clone())
            .await
            .unwrap();
        let filtered = team_demand_with_queue(&connection, team, Some(&[]), queued)
            .await
            .unwrap();
        db.finish().await;

        assert!(assigned.queued_builds.is_empty());
        assert_eq!(requeued.queued_builds, vec![unmet("x86_64-linux", &[], 1)]);
        assert!(filtered.queued_builds.is_empty());
    }

    #[tokio::test]
    async fn merges_unmet_builds_by_system_and_features() {
        let project = ProjectId::now_v7();
        let db = mock_db()
            .append_query_results([vec![grant(project)]])
            .append_query_results([vec![
                waiting(WaitingReason::workers(
                    vec![unmet("x86_64-linux", &["kvm", "big"], 2)],
                    1,
                    vec![],
                )),
                waiting(WaitingReason::workers(
                    vec![
                        unmet("x86_64-linux", &["big", "kvm"], 3),
                        unmet("aarch64-darwin", &[], 1),
                    ],
                    1,
                    vec![],
                )),
            ]])
            .into_connection();

        let demand = team_demand(&db, TeamId::now_v7(), None)
            .await
            .expect("demand");

        assert_eq!(
            demand.builds,
            vec![
                unmet("aarch64-darwin", &[], 1),
                unmet("x86_64-linux", &["big", "kvm"], 5),
            ]
        );
    }

    #[tokio::test]
    async fn counts_eval_network_and_secrets_gaps() {
        let db = mock_db()
            .append_query_results([vec![grant(ProjectId::now_v7())]])
            .append_query_results([vec![
                waiting(WaitingReason::eval_workers(EvalCapability::Eval, 0)),
                waiting(WaitingReason::eval_workers(EvalCapability::Eval, 2)),
                waiting(WaitingReason::eval_workers(EvalCapability::Network, 0)),
                waiting(WaitingReason::eval_workers(EvalCapability::Secrets, 1)),
                waiting(WaitingReason::Draining),
            ]])
            .into_connection();

        let demand = team_demand(&db, TeamId::now_v7(), None)
            .await
            .expect("demand");

        assert_eq!((demand.eval, demand.network, demand.secrets), (2, 1, 1));
        assert!(demand.builds.is_empty());
    }

    #[tokio::test]
    async fn team_demand_counts_only_waiting_evaluations_of_projects_with_granted_workers_and_honors_project_filter()
     {
        let [granted_a, granted_b, ungranted, building] = [(); 4].map(|_| EvaluationId::now_v7());
        let db = gradient_fixtures::shape::shape()
            .evaluation(granted_a)
            .evaluation_status(EvaluationStatus::Waiting)
            .evaluation(granted_b)
            .evaluation_status(EvaluationStatus::Waiting)
            .evaluation(ungranted)
            .evaluation_status(EvaluationStatus::Waiting)
            .evaluation(building)
            .add_team_worker_with_team_grants_for_evaluation_projects(
                "w1",
                &[granted_a, granted_b, building],
            )
            .into_database()
            .await;
        let reasons = [
            (
                granted_a,
                WaitingReason::workers(vec![unmet("x86_64-linux", &[], 2)], 1, vec![]),
            ),
            (
                granted_b,
                WaitingReason::eval_workers(EvalCapability::Network, 0),
            ),
            (
                ungranted,
                WaitingReason::workers(vec![unmet("aarch64-linux", &[], 7)], 1, vec![]),
            ),
            (
                building,
                WaitingReason::workers(vec![unmet("riscv64-linux", &[], 9)], 1, vec![]),
            ),
        ];
        for (evaluation, reason) in reasons {
            db.execute(&format!(
                "UPDATE evaluation SET waiting_reason = '{}'::jsonb WHERE id = '{evaluation}'",
                reason.to_json()
            ))
            .await;
        }
        let team = db.rows::<ETeam>().await[0].id;
        let project_of_b = db.project_of(granted_b).await;

        let everything = team_demand(&db.connection(), team, None).await.unwrap();
        let only_b = team_demand(&db.connection(), team, Some(&[project_of_b]))
            .await
            .unwrap();
        let nothing = team_demand(&db.connection(), TeamId::now_v7(), None)
            .await
            .unwrap();
        db.finish().await;

        assert_eq!(everything.builds, vec![unmet("x86_64-linux", &[], 2)]);
        assert_eq!(everything.network, 1);
        assert!(only_b.builds.is_empty());
        assert_eq!(only_b.network, 1);
        assert_eq!(nothing, TeamDemand::default());
    }
}

use super::*;
use axum::{body::Body, routing::get};
use tempfile::tempdir;
use tower::ServiceExt;

const OP: &str = "operator-abcdefghijklmnopqrstuvwxyz";
const WORK: &str = "worker-abcdefghijklmnopqrstuvwxyz";

pub(crate) fn access(tenant: &str, suffix: &str) -> Result<Access> {
    let root = tempdir()?;
    let file = root.path().join("access");
    std::fs::write(
        &file,
        json!({"tenant":tenant, "operator":format!("{OP}{suffix}"),
        "worker":format!("{WORK}{suffix}")})
        .to_string(),
    )?;
    Access::load(Some(&file))
}

#[test]
fn invalid_files_and_mismatched_volumes_fail_closed() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("keys");
    assert!(Access::load(Some(&path)).is_err());
    for bad in [
        json!({}),
        json!({"tenant":"", "worker":WORK, "operator": OP}),
        json!({"tenant":"a","worker":OP,"operator":OP}),
        json!({"tenant":"a","worker":"short","operator":OP}),
        json!({"tenant":"a","worker":WORK,"operator":format!("{OP} ")}),
        json!({"tenant":"a","worker":WORK,"operator":OP,"extra":1}),
    ] {
        std::fs::write(&path, bad.to_string())?;
        let err = Access::load(Some(&path)).err().unwrap();
        assert!(!err.to_string().contains(OP));
    }
    let db = Connection::open_in_memory()?;
    let anonymous = Access::load(None)?;
    anonymous.bind_volume(&db, false)?;
    let a = access("a", "")?;
    assert!(a.bind_volume(&db, true).is_err());
    a.bind_volume(&db, false)?;
    assert!(anonymous.bind_volume(&db, false).is_err());
    assert!(access("b", "")?.bind_volume(&db, false).is_err());
    access("a", "-rotated")?.bind_volume(&db, true)?;
    Ok(())
}

#[test]
fn worker_is_authenticated_but_cannot_administer() -> Result<()> {
    let a = access("a", "")?;
    let request = |tokens: &[&str]| {
        let mut q = tonic::Request::new(());
        for token in tokens {
            q.metadata_mut()
                .append("x-spooltail-token", token.parse().unwrap());
        }
        q
    };
    for tokens in [vec![], vec!["wrong"], vec![OP, WORK]] {
        assert_eq!(
            a.intercept(request(&tokens)).unwrap_err().code(),
            tonic::Code::Unauthenticated
        );
    }
    operator(&Access::default().intercept(request(&[]))?)?;
    operator(&a.intercept(request(&[OP]))?)?;
    assert_eq!(
        operator(&a.intercept(request(&[WORK]))?)
            .unwrap_err()
            .code(),
        tonic::Code::PermissionDenied
    );
    Ok(())
}

#[tokio::test]
async fn http_fails_closed_before_handlers() -> Result<()> {
    let app = Router::new().route("/", get(|| async { "secret" }));
    let a = access("a", "")?;
    let request = |tokens: &[&str]| {
        let mut q = Request::builder();
        for t in tokens {
            q = q.header(AUTHORIZATION, format!("Bearer {t}"));
        }
        q.body(Body::empty()).unwrap()
    };
    assert_eq!(
        Access::default()
            .protect(app.clone())
            .oneshot(request(&[]))
            .await?
            .status(),
        StatusCode::OK
    );
    let app = a.protect(app);
    for tokens in [vec![], vec![WORK], vec![OP, OP]] {
        let reply = app.clone().oneshot(request(&tokens)).await?;
        assert_eq!(reply.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(reply.headers()["www-authenticate"], "Bearer");
    }
    assert_eq!(app.oneshot(request(&[OP])).await?.status(), StatusCode::OK);
    Ok(())
}

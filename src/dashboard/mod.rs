//! Serve only embedded assets. No filesystem paths come from requests.
use crate::Broker;
use axum::{
    Router,
    http::header,
    response::{IntoResponse, Redirect},
    routing::get,
};

fn asset(media: &'static str, body: impl IntoResponse) -> impl IntoResponse {
    (
        [
            (header::CONTENT_TYPE, media),
            (header::CACHE_CONTROL, "no-store"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::REFERRER_POLICY, "no-referrer"),
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; script-src 'self'; style-src 'self'; font-src 'self'; img-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'",
            ),
        ],
        body,
    )
}

pub fn routes() -> Router<Broker> {
    Router::new()
        .route(
            "/dashboard",
            get(|| async { Redirect::permanent("dashboard/") }),
        )
        .route(
            "/dashboard/",
            get(|| async { asset("text/html; charset=utf-8", include_str!("index.html")) }),
        )
        .route(
            "/dashboard/app.js",
            get(|| async { asset("text/javascript; charset=utf-8", include_str!("app.js")) }),
        )
        .route(
            "/dashboard/style.css",
            get(|| async { asset("text/css; charset=utf-8", include_str!("style.css")) }),
        )
        .route(
            "/dashboard/fonts/Manrope-4.505.woff2",
            get(|| async {
                asset(
                    "font/woff2",
                    include_bytes!("fonts/Manrope-4.505.woff2").as_slice(),
                )
            }),
        )
        .route(
            "/dashboard/fonts/Manrope-OFL.txt",
            get(|| async {
                asset(
                    "text/plain; charset=utf-8",
                    include_str!("fonts/Manrope-OFL.txt"),
                )
            }),
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Store;
    use axum::{
        body::Body,
        http::{Request, StatusCode},
    };
    use tower::ServiceExt;

    #[tokio::test]
    async fn serve_only_embedded_files_with_restricted_content_policy() -> anyhow::Result<()> {
        let dir = tempfile::tempdir()?;
        let app: Router = routes().with_state(Broker::new(Store::open(dir.path())?));
        let request = |uri: &str| {
            app.clone()
                .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        };
        let redirect = request("/dashboard").await?;
        assert_eq!(redirect.status(), StatusCode::PERMANENT_REDIRECT);
        assert_eq!(redirect.headers()[header::LOCATION], "dashboard/");
        for (path, mime) in [
            ("/dashboard/", "text/html"),
            ("/dashboard/app.js", "text/javascript"),
            ("/dashboard/style.css", "text/css"),
            ("/dashboard/fonts/Manrope-4.505.woff2", "font/woff2"),
            ("/dashboard/fonts/Manrope-OFL.txt", "text/plain"),
        ] {
            let response = request(path).await?;
            assert_eq!(response.status(), StatusCode::OK);
            let headers = response.headers();
            assert_eq!(headers[header::CACHE_CONTROL], "no-store");
            assert_eq!(headers[header::X_CONTENT_TYPE_OPTIONS], "nosniff");
            assert!(headers[header::CONTENT_TYPE].to_str()?.starts_with(mime));
            let policy = headers[header::CONTENT_SECURITY_POLICY].to_str()?;
            assert!(policy.contains("default-src 'none'"));
            assert!(policy.contains("font-src 'self';"));
            assert!(policy.contains("frame-ancestors 'none'"));
            assert!(!policy.contains("unsafe-inline"));
        }
        assert_eq!(
            request("/dashboard/mod.rs").await?.status(),
            StatusCode::NOT_FOUND
        );
        Ok(())
    }
}

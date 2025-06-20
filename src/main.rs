use clap::Parser;
use futures::FutureExt;
use futures::future::BoxFuture;
use futures::{StreamExt, stream::FuturesUnordered};
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use iceberg_catalog_rest::{RestCatalog, RestCatalogConfig};
use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::timeout;

/// Defines an OperationFn factory function.
/// - `$fn_name`: the function name to generate.
/// - `($($arg:ident : $arg_ty:ty),*)`: the list of arguments (each must be `Clone`-able).
/// - `$ret_ty`: the success output type of the operation.
/// - `$err_ty`: the error output type of the operation.
/// - `$body`: an async block body that returns `Result<$ret_ty, iceberg::Error>`.
macro_rules! define_operation {
    (
        $fn_name:ident,
        ($($arg:ident : $arg_ty:ty),*),
        $ret_ty:ty,
        $err_ty:ty,
        $body:block
    ) => {
        fn $fn_name($($arg: $arg_ty),*) -> impl OperationFn<$ret_ty, $err_ty> {
            move |_| {
                $(let $arg = $arg.clone(); )*
                async move $body
                .boxed()
            }
        }
    };
}

#[derive(Parser, Debug)]
#[command(version, about, long_about = None)]
struct Args {
    // Total number of tasks (API calls) to dispatch
    #[arg(short, long, default_value_t = 100)]
    num_tasks: usize,

    // Interval between dispatched tasks, in milliseconds
    #[arg(short, long, default_value_t = 10)]
    interval: u64,

    // Timeout for each individual task, in seconds
    #[arg(short, long, default_value_t = 65)]
    timeout: u64,

    // Add a custom HTTP header, e.g., 'X-Custom-Header:value'
    #[arg(short = 'H', long = "header")]
    headers: Vec<HeaderPair>,
}

#[derive(Debug, PartialEq)]
pub enum HeaderParseError {
    InvalidFormat,
}

impl fmt::Display for HeaderParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            HeaderParseError::InvalidFormat => {
                write!(f, "Invalid header format, expected 'key:value'")
            }
        }
    }
}

impl Error for HeaderParseError {}

#[derive(Debug, Clone)]
pub struct HeaderPair {
    pub key: String,
    pub value: String,
}

impl FromStr for HeaderPair {
    type Err = HeaderParseError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        let parts: Vec<&str> = s.splitn(2, ':').collect();
        if parts.len() == 2 {
            Ok(HeaderPair {
                key: parts[0].trim().into(),
                value: parts[1].trim().into(),
            })
        } else {
            Err(HeaderParseError::InvalidFormat)
        }
    }
}

#[derive(Debug)]
pub struct Measurement<T> {
    pub id: usize,
    pub duration: Duration,
    pub result: T,
}

#[derive(Debug)]
pub enum TaskError<E> {
    Timeout(usize),
    Service(usize, E),
}

type TaskResult<T, E> = Result<Measurement<T>, TaskError<E>>;
type Operation<T, E> = BoxFuture<'static, Result<T, E>>;
type Task<T, E> = BoxFuture<'static, TaskResult<T, E>>;

pub trait OperationFn<T, E>: Fn(usize) -> Operation<T, E> + Send + Sync + 'static {}
impl<T, E, F> OperationFn<T, E> for F where F: Fn(usize) -> Operation<T, E> + Send + Sync + 'static {}

async fn dispatch_tasks<T, E, F>(
    num_tasks: usize,
    interval_between_tasks: Duration,
    task_timeout: Duration,
    operation_fn: F,
    tx: mpsc::Sender<Task<T, E>>,
) where
    T: fmt::Debug + Send + 'static,
    E: fmt::Debug + Send + 'static,
    F: OperationFn<T, E>,
{
    let rps = 1000.0 / interval_between_tasks.as_millis() as f64;
    println!(
        "\n--- Dispatching {} tasks with {:?} interval ({:.1} RPS) and {:?} timeout ---",
        num_tasks, interval_between_tasks, rps, task_timeout
    );

    for id in 1..=num_tasks {
        let operation_fut = operation_fn(id);

        let task_for_channel = async move {
            let start = Instant::now();
            let timed_fut = timeout(task_timeout, operation_fut).await;
            let duration = start.elapsed();

            match timed_fut {
                Ok(Ok(result)) => Ok(Measurement {
                    id,
                    duration,
                    result,
                }),
                Ok(Err(service_error)) => Err(TaskError::Service(id, service_error)),
                Err(_) => Err(TaskError::Timeout(id)),
            }
        };

        let boxed_task: Task<T, E> = Box::pin(task_for_channel);
        if tx.send(boxed_task).await.is_err() {
            eprintln!("Error: results processor shut down unexpectedly.");
            break;
        }
        tokio::time::sleep(interval_between_tasks).await;
    }
}

async fn process_results<T, E>(
    mut rx: mpsc::Receiver<Task<T, E>>,
    total_tasks: usize,
) -> Vec<Measurement<T>>
where
    T: fmt::Debug,
    E: fmt::Debug,
{
    let mut tasks = FuturesUnordered::new();
    let mut successful_measurements = Vec::new();
    let mut tasks_remaining = total_tasks;

    println!("\n--- Live test results ---");

    loop {
        tokio::select! {
            Some(task) = rx.recv() => tasks.push(task),

            Some(result) = tasks.next() => {
                tasks_remaining -= 1;
                match result {
                    Ok(measurement) => {
                        println!(
                            "[SUCCESS] Request: {:>5}\tLatency: {:>8.2?}\tResult: {:?}\tRemaining: {:>5}",
                            measurement.id, measurement.duration, measurement.result, tasks_remaining
                        );
                        successful_measurements.push(measurement);
                    }
                    Err(TaskError::Service(id, e)) => {
                        println!(
                            "[ERROR]   Request: {:>5}\tRemaining: {:>5}\tError: {:?}",
                            id, tasks_remaining, e
                        );
                    }
                    Err(TaskError::Timeout(id)) => {
                        println!(
                            "[TIMEOUT] Request: {:>5}\tRemaining: {:>5}",
                            id, tasks_remaining
                        );
                    }
                }
            },
            else => break,
        }
    }
    println!("--- {} tasks are done ---", total_tasks);
    successful_measurements
}

async fn report_final_statistics<T>(
    processor_handle: JoinHandle<Vec<Measurement<T>>>,
    total_tasks: usize,
) where
    T: fmt::Debug,
{
    match processor_handle.await {
        Ok(measurements) => {
            if !measurements.is_empty() {
                let success_ratio = measurements.len() as f64 / total_tasks as f64;
                println!(
                    "\n--- Final statistics for {} successful calls ({:.2}%) ---",
                    measurements.len(),
                    success_ratio * 100.0
                );

                let mut latencies: Vec<Duration> =
                    measurements.iter().map(|m| m.duration).collect();
                latencies.sort();

                let min_latency = latencies.first().unwrap();
                let max_latency = latencies.last().unwrap();
                let total_latency_sum: Duration = latencies.iter().sum();
                let avg_latency = total_latency_sum / latencies.len() as u32;

                let p99_position = 0.99 * (latencies.len() - 1) as f64;
                let p99_latency = if p99_position.fract() == 0.0 {
                    latencies[p99_position as usize]
                } else {
                    let lower_index = p99_position.floor() as usize;
                    let upper_index = p99_position.ceil() as usize;
                    let weight = p99_position.fract();
                    let lower_val = latencies[lower_index].as_nanos() as f64;
                    let upper_val = latencies[upper_index].as_nanos() as f64;
                    let interpolated_nanos = lower_val + weight * (upper_val - lower_val);
                    Duration::from_nanos(interpolated_nanos as u64)
                };

                println!("  Min Latency: {:?}", min_latency);
                println!("  Avg Latency: {:?}", avg_latency);
                println!("  P99 Latency: {:?}", p99_latency);
                println!("  Max Latency: {:?}", max_latency);
            } else {
                println!("\nNo calls succeeded, no final statistics to display.");
            }
        }
        Err(e) => eprintln!("Processor task panicked: {}", e),
    }
}

fn new_iceberg_catalog(uri: &str, headers: Vec<HeaderPair>) -> Arc<RestCatalog> {
    let mut props = HashMap::new();
    for header in headers {
        props.insert(header.key, header.value);
    }
    let config = RestCatalogConfig::builder()
        .uri(uri.into())
        .props(props)
        .build();
    println!("Catalog URI: {}", uri);
    Arc::new(RestCatalog::new(config))
}

define_operation!(
    iceberg_list_namespaces,
    (catalog: Arc<RestCatalog>, parent: Option<Arc<NamespaceIdent>>),
    usize, iceberg::Error,
    {
        let list = catalog.list_namespaces(parent.as_deref()).await?;
        Ok(list.len())
    }
);

define_operation!(
    iceberg_list_tables,
    (catalog: Arc<RestCatalog>, namespace: Arc<NamespaceIdent>),
    Vec<String>, iceberg::Error,
    {
        let tables = catalog.list_tables(&namespace).await?;
        Ok(tables.into_iter().map(|t| t.name).collect())
    }
);

define_operation!(
    iceberg_load_table,
    (catalog: Arc<RestCatalog>, table_ident: Arc<TableIdent>),
    Option<u64>, iceberg::Error,
    {
        let table = catalog.load_table(&*table_ident).await?;
        let result = table
            .metadata()
            .current_snapshot()
            .and_then(|s| s.summary().additional_properties.get("total-files-size"))
            .and_then(|v| v.parse().ok());
        Ok(result)
    }
);

#[tokio::main]
async fn main() {
    const REST_URI: &str = "https://lakehouse-gateway.us1.staging.dog/internal/catalog";
    let args = Args::parse();
    let catalog = new_iceberg_catalog(REST_URI, args.headers);

    let dna_ns = Arc::new(NamespaceIdent::new("dna".into()));
    let operation1 = iceberg_list_namespaces(Arc::clone(&catalog), Some(dna_ns.clone()));
    let operation2 = iceberg_list_tables(Arc::clone(&catalog), dna_ns.clone());
    let census_table = Arc::new(TableIdent::new(
        dna_ns.as_ref().clone(),
        "census_inverted".into(),
    ));
    let operation3 = iceberg_load_table(Arc::clone(&catalog), census_table.clone());

    let (tx, rx) = mpsc::channel(args.num_tasks);
    let measurements = tokio::spawn(process_results(rx, args.num_tasks));

    let dispatch_interval = Duration::from_millis(args.interval);
    let task_timeout = Duration::from_secs(args.timeout);

    dispatch_tasks(
        args.num_tasks,
        dispatch_interval,
        task_timeout,
        operation3,
        tx,
    )
    .await;

    report_final_statistics(measurements, args.num_tasks).await;
}

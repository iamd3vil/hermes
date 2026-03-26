#[derive(Debug, Clone, Copy)]
pub(crate) enum FailoverTarget {
    Source,
    Destination,
}

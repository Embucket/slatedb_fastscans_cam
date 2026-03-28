use crate::block_iterator_v2::BlockIteratorV2;
use crate::db_state::{SortedRun, SsTableView};
use crate::error::SlateDBError;
use crate::flatbuffer_types::SsTableIndexOwned;
use crate::format::block::Block;
use crate::format::sst::SST_FORMAT_VERSION_V2;
use crate::iter::{IterationOrder, RowEntryIterator};
use crate::tablestore::TableStore;
use crate::types::{KeyValue, ValueDeletable};
use std::collections::VecDeque;
use std::sync::Arc;

/// A fast batch scan iterator that bypasses the merge iterator stack.
/// It reads blocks sequentially from SSTs and batch-decodes entries.
///
/// This is most effective when data is in sorted runs (post-compaction)
/// or when scanning a single L0 SST.
pub struct FastBatchScan {
    table_store: Arc<TableStore>,
    /// SSTs to scan, in order
    ssts: VecDeque<SsTableView>,
    /// Current SST's index
    current_index: Option<Arc<SsTableIndexOwned>>,
    /// Current SST view
    current_sst: Option<SsTableView>,
    /// Current block index within the SST
    current_block_idx: usize,
    /// Total blocks in current SST
    total_blocks: usize,
    /// Buffered decoded entries from current block
    buffer: VecDeque<KeyValue>,
    /// Prefetched blocks
    prefetched_blocks: VecDeque<Arc<Block>>,
    /// How many blocks to prefetch at once
    prefetch_size: usize,
    /// Next block index to prefetch
    next_prefetch_idx: usize,
    /// Whether we're done
    exhausted: bool,
}

impl FastBatchScan {
    /// Create a new FastBatchScan over a list of SST views.
    pub(crate) fn new(
        ssts: VecDeque<SsTableView>,
        table_store: Arc<TableStore>,
        prefetch_size: usize,
    ) -> Self {
        Self {
            table_store,
            ssts,
            current_index: None,
            current_sst: None,
            current_block_idx: 0,
            total_blocks: 0,
            buffer: VecDeque::new(),
            prefetched_blocks: VecDeque::new(),
            prefetch_size,
            next_prefetch_idx: 0,
            exhausted: false,
        }
    }

    /// Create from L0 SSTs in the current DB state.
    pub(crate) fn from_l0(
        l0: &VecDeque<SsTableView>,
        table_store: Arc<TableStore>,
    ) -> Self {
        // L0 SSTs are newest-first; for a full scan we reverse to oldest-first
        // so keys come out in approximately correct order within each SST.
        // Note: L0 SSTs may overlap, so this doesn't guarantee global order.
        let ssts: VecDeque<SsTableView> = l0.iter().rev().cloned().collect();
        Self::new(ssts, table_store, 8)
    }

    /// Create from sorted runs.
    pub(crate) fn from_sorted_runs(
        compacted: &[SortedRun],
        table_store: Arc<TableStore>,
    ) -> Self {
        let mut ssts = VecDeque::new();
        for sr in compacted {
            for sst in &sr.sst_views {
                ssts.push_back(sst.clone());
            }
        }
        Self::new(ssts, table_store, 8)
    }

    async fn advance_sst(&mut self) -> Result<bool, SlateDBError> {
        if let Some(sst) = self.ssts.pop_front() {
            let index = self
                .table_store
                .read_index(&sst.sst, true)
                .await?;
            let total_blocks = index.borrow().block_meta().len();
            self.current_index = Some(index);
            self.current_sst = Some(sst);
            self.current_block_idx = 0;
            self.total_blocks = total_blocks;
            self.prefetched_blocks.clear();
            self.next_prefetch_idx = 0;
            Ok(true)
        } else {
            self.exhausted = true;
            Ok(false)
        }
    }

    async fn prefetch_blocks(&mut self) -> Result<(), SlateDBError> {
        if self.next_prefetch_idx >= self.total_blocks {
            return Ok(());
        }
        let sst = self.current_sst.as_ref().unwrap();
        let index = self.current_index.as_ref().unwrap();
        let end = std::cmp::min(
            self.next_prefetch_idx + self.prefetch_size,
            self.total_blocks,
        );
        let blocks = self
            .table_store
            .read_blocks_using_index(
                &sst.sst,
                index.clone(),
                self.next_prefetch_idx..end,
                true,
            )
            .await?;
        for block in blocks {
            self.prefetched_blocks.push_back(block);
        }
        self.next_prefetch_idx = end;
        Ok(())
    }

    /// Get the next batch of key-value pairs.
    /// Returns an empty vec when exhausted.
    pub async fn next_batch(
        &mut self,
        batch_size: usize,
    ) -> Result<Vec<KeyValue>, crate::Error> {
        let mut result = Vec::with_capacity(batch_size);

        while result.len() < batch_size {
            // Drain buffer first
            while result.len() < batch_size {
                if let Some(kv) = self.buffer.pop_front() {
                    result.push(kv);
                } else {
                    break;
                }
            }
            if result.len() >= batch_size {
                break;
            }

            // Need more data - get next block
            if self.exhausted {
                break;
            }

            // Initialize first SST if needed
            if self.current_sst.is_none() {
                if !self.advance_sst().await? {
                    break;
                }
            }

            // Check if current SST is exhausted
            if self.current_block_idx >= self.total_blocks {
                if !self.advance_sst().await? {
                    break;
                }
                continue;
            }

            // Prefetch blocks if needed
            if self.prefetched_blocks.is_empty() {
                self.prefetch_blocks().await?;
            }

            // Decode next block
            if let Some(block) = self.prefetched_blocks.pop_front() {
                self.current_block_idx += 1;
                let sst = self.current_sst.as_ref().unwrap();
                let sst_version = sst.sst.format_version;

                if sst_version == SST_FORMAT_VERSION_V2 {
                    let mut block_iter =
                        BlockIteratorV2::new(block, IterationOrder::Ascending);
                    block_iter.init().await?;
                    // Batch decode all entries in this block
                    let entries = block_iter.next_batch(usize::MAX).await?;
                    for entry in entries {
                        match entry.value {
                            ValueDeletable::Tombstone => continue,
                            _ => {
                                self.buffer.push_back(KeyValue::from(entry));
                            }
                        }
                    }
                }
            }
        }

        Ok(result)
    }
}

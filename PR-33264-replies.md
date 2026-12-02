# PR 33264: proposed replies to Avi's review

Drafts only. Nothing here was posted, and the fixup commits are local to `pr-33264` (not pushed).

Each thread has a status:

- **Fixed**: a fixup commit addresses it. The reply only reports that.
- **Reply only**: no code change is proposed.
- **Promises work**: the reply says you will change something that is not done yet. Do the work, or edit the reply.
- **Your call**: a design decision. The reply follows my recommendation; change it if you decide otherwise.

| # | Thread | Status |
|---|---|---|
| 1 | `thrift.cc:49` branchless varint | Reply only |
| 2 | `thrift.cc:252` what `read_string()` reads | Reply only |
| 3 | `thrift.cc:386` explicit switch | Fixed (`ecb50e44cc`) |
| 4 | `thrift.cc:394` `maybe_yield()` | Reply only |
| 5 | `thrift.hh:181` trailing NUL | Fixed (`cfbbfb43c0`, and `fd6968b56b`, `5d179e37a0`, `69f9d1ff2b` for the sibling limit) |
| 6 | `thrift.hh:260`, `:279` constrain `OnField` | Fixed (`d578601e2a`) |
| 7 | `configure.py:1042` where is the test | Reply only |
| 8 | `install-dependencies.sh:70` Conan | Your call |
| 9 | `bit_util.cc:45` branchless ULEB128 | Reply only |
| 10 | `bit_util.cc:66` constrain `T` | Fixed (`affd928807`) |
| 11 | `bit_util.cc:82` SIMD and specializations | Reply only |
| 12 | `metadata.cc:232` constraints, templates | Fixed (`bd977c1e32`), plus a question back |
| 13 | `fetcher.hh:221` `error` and `done` | Your call |
| 14 | `fetcher.hh:230` multiset, one tracker for all files | Fixed as a comment (`30b34cbd2e`), plus a reply |
| 15 | `version.hh:26` Parquet as a variant of `mt`/`mu` | Your call |
| 16 | `config.cc:1534` cluster config | Promises work |
| 17 | Top-level comment | Promises work (one item), Your call (Conan) |

No reply is needed for "Very good" (`reader_cache.hh:35`) and "Wow!".

---

## 1. `sstables/parquet/thrift.cc:49`: branchless varint

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732365204

> Surely this is screaming for a branchless implementation (can follow up)

**Status:** Reply only.

````markdown
Noted for a follow-up.
````

## 2. `sstables/parquet/thrift.cc:252`: what `read_string()` reads

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732378602

> Is this used for internally generated strings only (or limited length strings like column names)?

**Status:** Reply only.

````markdown
Yes.
````

## 3. `sstables/parquet/thrift.cc:386`: explicit switch

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732383244

> It's better to be explicit, I don't expect types to be added to Thrift, but still.

**Status:** Fixed in `ecb50e44cc`.

````markdown
Done. The switch lists every type now.
````

## 4. `sstables/parquet/thrift.cc:394`: `maybe_yield()`

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732400192

> This isn't reliable. A continuation or a coroutine that is launched in a thread thinks it's in a thread, but it isn't.

**Status:** Reply only. No code change.

An explicit `utils::can_yield` version existed as five fixups and was dropped. It is kept on the local branch `pr-33264-can-yield` (on top of the other nine fixups), in case Avi still wants it.

Why no change:

- **Yielding there works.** A coroutine or a continuation that a thread calls runs on the thread's stack until it first suspends. `running_in_thread()` is true exactly then, and `future::get()` relies on the same test (`seastar/src/core/future.cc:238`). Once the reactor resumes the coroutine, the test is false.
- **9 of the 12 calls are only reached from a thread.** These are the footer parser and serializer (`metadata.cc`) and `byte_array_values::encode()` (`encoding.cc`). Their callers are `read_file_summary()`, the verifier's footer check, `write_file_metadata()` and the writer. Tests also call them.
- **3 calls can be reached from a coroutine.** They are in `decoder::skip_value()`, while it skips a list, a map or a struct. The coroutines are `decode_offset_index_block()`, `decoded_page::check()`, `check_dictionary_page()` and the verifier's `read_header()`.
- **A yield there is harmless.** Each of the four parses a buffer that only it uses, and has a `co_await` next to the parser call.
- **Our files don't get there.** `write_page_header()` and `write_offset_index()` write no compound field that the parsers skip.

What the explicit version would cost: a caller that forgets `can_yield::yes` silently loses its preemption points.

What I did not check: every caller further up the reader for code that assumes it is not preempted. They reach these coroutines with `co_await`, so they expect a suspension there.

````markdown
I think it's safe here, so I'd rather keep it. Tell me if you still want an explicit flag.

A coroutine or a continuation that a thread calls runs on the thread's stack until it first suspends. So the check is true exactly when there is a thread to switch out, and yielding there works. `future::get()` relies on the same check. What such a yield could break is code that assumes it isn't preempted there.

The helper has 12 calls:

- 9 are in the footer parser, the footer serializer and the byte array encoder. Their callers run directly in a thread: `read_file_summary()`, the verifier and the writer.
- 3 are in `decoder::skip_value()`, while it skips a list, a map or a struct. Only these can run in a coroutine: `decode_offset_index_block()`, `decoded_page::check()`, `check_dictionary_page()` and the verifier's `read_header()`.

Each of those four parses a buffer that only it uses, and has a `co_await` next to the parser call. One more preemption point there changes nothing. And our writer writes no compound field that these parsers skip, so they only get there with a foreign file.

The alternative is a `utils::can_yield` that the caller passes down. It would yield in the same places as today, and a caller that forgets it would silently lose its preemption points.
````

## 5. `sstables/parquet/thrift.hh:181`: trailing NUL

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732409312

> sstring will include a trailing NUL, so pedantry requires us to subtract it.

**Status:** Fixed in `cfbbfb43c0`.

`max_key_value_size` (`metadata.hh`) had the same off-by-one, so I fixed it too, in three separate fixups (`fd6968b56b`, `5d179e37a0`, `69f9d1ff2b`). The last one changes "at most 128 KiB" to "at most 128 KiB - 1 bytes" in the format doc. Drop these three if you'd rather keep the round number there.

````markdown
Done, it's `(128 << 10) - 1` now. With 128 KiB, a string at the limit allocated exactly the large allocation warning threshold.

`max_key_value_size` had the same problem. Fixed too.
````

## 6. `sstables/parquet/thrift.hh:260` and `:279`: constrain `OnField`

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732411962
https://github.com/scylladb/scylladb/pull/33264#discussion_r4732412751

> Need a constraint on OnField.

> Here too

**Status:** Fixed in `d578601e2a`.

````markdown
Done, both are `std::invocable<const field_header&>`.
````

## 7. `configure.py:1042`: where is the test

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732414516

> test/boost/thrift.cc?

**Status:** Reply only.

````markdown
The tests are in `test/boost/parquet_codec_test.cc`, added three commits later in "test: add tests of the Parquet metadata codec".

They come after the metadata structures and the Arrow build change, because the same file checks the footer against Arrow.
````

## 8. `install-dependencies.sh:70`: Conan

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732425065

> As mentioned earlier you can now add dependencies via conan. See ./conanfile.py and badger @calebxyz relentlessly about it.

**Status:** Your call. Avi also offered to update the toolchain himself, and Botond asked about Conan too. The draft takes the Conan route. If you prefer the toolchain update, say so here and in the top-level reply instead.

````markdown
I'll try it. @calebxyz, does the Conan recipe for Arrow build with our toolchain's profile, with Parquet enabled? Only seven test binaries link it.

If it doesn't work out quickly, I'll take Avi's offer of the toolchain update.
````

## 9. `sstables/parquet/bit_util.cc:45`: branchless ULEB128

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732442617

> Also deserves a branchless follow-up.

**Status:** Reply only.

````markdown
Noted for a follow-up, with a measurement first. There is one of these per run or per block, not per value, and it is almost always one byte long.
````

## 10. `sstables/parquet/bit_util.cc:66`: constrain `T`

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732448730

> What's a T here? std::integral? Constrain.

**Status:** Fixed in `affd928807`.

````markdown
`uint32_t` or `uint64_t`. Done: the three helpers take `std::unsigned_integral` now.
````

## 11. `sstables/parquet/bit_util.cc:82`: SIMD and specializations

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732460824

> Probably deserves some SIMD work + specializations.

**Status:** Reply only.

````markdown
Agreed, as a follow-up. I'd start with a specialization per bit width, which also works on aarch64, and add SIMD where a profile shows it.

Of the three, this is the one I expect to matter: a point read decodes a whole page of every leaf.
````

## 12. `sstables/parquet/metadata.cc:232`: constraints, templates

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732483535

> Need constraints (also for Flush).
>
> Do we really need these to be template parameters and not std::function:s?

**Status:** Fixed in `bd977c1e32` (constraints). The templates stay, and the reply asks whether he wants them gone.

````markdown
Constrained both, and the internal `write_file_metadata()`.

They don't need to be templates for speed. I kept them because the two sources of row groups return different things: `md.row_groups[i]` by reference, and `row_group_source` by value. One type-erased signature would copy every row group in the first case.

If you prefer `noncopyable_function`s and the copy, I'll change it.
````

## 13. `sstables/parquet/fetcher.hh:221`: `error` and `done`

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732517024

> Is error redundant with done? Just set_exception() it.

**Status:** Your call. Nothing is changed. His suggestion works: `shared_promise` has `failed()`, and it doesn't warn about a failure that nobody observed. The draft keeps the field. If you switch, `index_load` has the same shape and should change with it.

````markdown
For the waiters, yes. But the error is also read without waiting:

- `reusable_request()` doesn't reuse a failed request.
- `take()` and the index paths check whether the failure was a `bad_alloc` (`failed_for_memory()`), to fetch again.

With only the promise, each of these would take a shared future and pull the exception out of it. I kept the field for that. I can switch if you prefer; `index_load` would change the same way.
````

## 14. `sstables/parquet/fetcher.hh:230`: multiset, one tracker for all files

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732521512
https://github.com/scylladb/scylladb/pull/33264#discussion_r4732525426
https://github.com/scylladb/scylladb/pull/33264#discussion_r4732528580

> Why multiset? To accomodate requests of different sizes at the same offset? Are those for multi-page requests or ... ?

> Shouldn't this be a single live request tracker for requests across all files?

> But different trackers for different scheduling groups?

**Status:** Fixed as a code comment in `30b34cbd2e`, plus this reply. One reply covers the three comments.

````markdown
Two requests can start at the same offset:

- A request whose read failed or came short is not reused. Its replacement can start at the same block while a page still holds the old one.
- A new range looks for a request to reuse only at its first and last block. So one of its requests in the middle can start where an older request does.

I added a comment.

On one tracker for all files: the set is per sstable reader, shared by its column cursors. It isn't a cache. It only keeps the block at the edge of two ranges from being read twice by that reader.

Sharing requests between readers would share buffers that are charged to one reader's permit, and issue them in one reader's scheduling group, as you say. That would be a cache of data pages, which this PR doesn't add, as for `mt`.
````

## 15. `sstables/version.hh:26`: Parquet as a variant of `mt`/`mu`

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732535852

> I think parquet should be a variant of mt (or rather mu) and expressed by having different components.
>
> It's too much to ask operators to track different variants.

**Status:** Your call. This one should be settled before merge, because it fixes the file names. The draft pushes back and offers a fallback.

The claims about `mu` come from the commit subjects of #32414 in the local `scylladb-mu` worktree. Check them before posting.

````markdown
I'd like to settle this before merge, since it decides the file names.

What operators see: `aa` isn't a value of `sstable_format`, and it has no entry in scylla.yaml. The only switch is the `sstable_data_format` option. Its cluster feature keeps it off until every node supports it, so there is nothing to hold off by hand during an upgrade.

On `mu`: as far as I can see in #32414, what it changes relative to `mt` is how the Data file is addressed: framed chunks, physical positions in the index, CompressionInfo read on demand. None of that exists for a Parquet Data file, whose index holds row ordinals. So Parquet "of `mt`" and "of `mu`" would be the same bytes under two names.

The cost you point at is real. `aa` repeats what `mt` says about Statistics, Scylla.db, the filter and the index, so a change to one of those needs a new version in both lines. The predicates in `version.hh` reduce that to adding the new version to a list.

If you still prefer one line of versions, I'd rather not use a component name. I'd keep `pq` in the format field and pair it with the `mt` version: `mt-<generation>-pq-Data.db`. The format already travels next to the version in file names, in the sstables registry and in streaming.

Which do you prefer?
````

## 16. `db/config.cc:1534`: cluster config

https://github.com/scylladb/scylladb/pull/33264#discussion_r4732551691

> Should use cluster config. Here it's better to use table-oriented config so we can override at cluster/keyspace/table levels.

**Status:** Promises work. Nothing is changed yet. Each cluster config option gets its own cluster feature, so consider exposing fewer of the four.

````markdown
Agreed for the four options that shape the file: the row group size, the page set size, the minimum page size and the dictionary limit. I'll make them table-oriented cluster config options, with validated ranges in place of the clamping.

I'd keep `parquet_writer_memory_fraction` in scylla.yaml. It is about the node's memory, not about the table.
````

## 17. Top-level comment

https://github.com/scylladb/scylladb/pull/33264#issuecomment-7259126920

**Status:** Mostly reply only. The last item promises work (a trace of the trades read, and a description fix). The Conan item is your call, as in thread 8.

````markdown
> There's the question of whether this should be synchronous, asynchronous (but launch sstable rewrites), or just set the format for new sstables.

It only sets the format of new sstables. `nodetool upgradesstables` rewrites the sstables whose format differs from the table's choice. A synchronous changeover can follow #31923.

> Maybe it should be a variant of `mt` (just different components)

Answered in the thread on `sstables/version.hh`.

> I can do this. Or you can try the new conan support

I'll try Conan first, see the thread on `install-dependencies.sh`.

> How is 8 MiB measured? In Parquet usage or in our bloated usage?

In Parquet bytes: the encoded and compressed pages of the open row group, plus the raw size of the values not yet encoded. So a full row group is about 8 MiB of the file.

> Still I think the default should be lower.

What pulls the other way is the footer. In the benchmark files it takes 60 to 80 bytes per leaf per row group (section 6.1 of the benchmark doc), and it is read and summarized when the sstable is opened.

- At 8 MiB, that is about 0.1 MB of footer per GiB of data for a table with 10 leaves, and 1.8 MB per GiB for the one with 171.
- At 1 MiB, it is eight times that.

Writer memory is bounded by the 5% budget either way. I haven't measured other sizes. What size did you have in mind, and what should it improve? I can add a run to the benchmark.

> How come? If the file takes a third of the space, a large-partition read should take a third of the bandwidth.

That sentence was about CPU. I'll fix the description.

The bytes don't follow the file size at these partition sizes. Parquet relative to `mt`, for whole-partition reads:

| Dataset | File size | CPU | Bytes read |
|---|---|---|---|
| trades | 0.56 | 0.99 | 0.96 |
| isd_lite | 0.32 | 1.06 | 1.67 |
| fhvhv_trips | 0.62 | 1.04 | 3.21 |

Two things add bytes: every request is rounded to 4 KiB blocks, and the first and the last page of each leaf are read whole. A partition of isd_lite is about 35 KiB of the file over 12 leaves, so about 3 KiB per leaf, less than one block.

trades is large enough (1.2 MiB per partition) that it should get close to 0.56, and it doesn't. I don't think those two causes explain all of it. I'll trace that read request by request and report here.
````

### Proposed edit to the PR description

In the "I/O and CPU" list, replace:

> A read of a whole partition costs about the same as `mt` when partitions have thousands of rows, and 6 to 18 times more when they have a few rows.

with:

> A read of a whole partition costs about the same CPU as `mt` when partitions have thousands of rows, and 6 to 18 times more when they have a few rows. It reads 0.96 to 3.2 times the bytes even for those large partitions, because requests are rounded to 4 KiB blocks and the edge pages of each leaf are read whole.

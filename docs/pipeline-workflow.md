```mermaid
flowchart TB

%% The LUX pipeline: how records get in, what the artifacts feed, and what a
%% `lux build` does with them. Solid arrows move records; dotted arrows are
%% lookups (a store read while a step runs). Cylinders are stores.
%%
%% Removed: the external sources' reconciledRecordcache tables (never
%% written, #526), recordcache2 (written by merge, read by nothing, #527)
%% and the marklogic results' record cache (#525).

    %% ------------------------------------------------------------------ outside
    subgraph WORLD["Outside the pipeline"]
        direction LR
        yale_as["Yale units' ActivityStreams<br/>ycba, yuag, ypm, ipch, pmc, ils"]
        getty_as["Getty ActivityStreams<br/>aat, ulan, tgn, getty_museum"]
        dump_sites["Dump files<br/>Yale exports and ILS files;<br/>LC, Getty, DNB, BnF, BNE, Wikidata,<br/>Wikimedia, GeoNames, WOF, ORCID, GBIF, ..."]
        record_apis["Authorities' record URLs<br/>one record at a time"]
        sparql_eps["SPARQL endpoints<br/>Getty, Wikidata"]
        gsheet["Curators' Google Sheet"]
        chai["chai-engine<br/>AI results"]
        ycba_s3["YCBA link CSVs on S3"]
    end

    %% ------------------------------------------------------------- acquisition
    subgraph ACQ["Getting records in"]
        direction TB
        download["lux download<br/>input_files, remoteDumpFile, rsync"]
        dumps[("dumps_dir<br/>downloaded files")]
        load["lux load<br/>dump files into the datacache"]
        harvest["lux harvest<br/>ActivityStreams changes since last time"]
        refetch["lux refetch<br/>refresh records a recordcache used"]
        changes[("change log<br/>data_dir/changes/&lt;source&gt;.jsonl<br/>read by lux update")]
    end

    %% ------------------------------------------------------------------ stores
    subgraph PG["Postgres: one set of caches per source"]
        direction TB
        subgraph INTERNAL["Internal sources: ycba, yuag, ypm, ipch, pmc, ils"]
            int_dc[("datacache<br/>raw Yale records")]
            int_rc[("recordcache<br/>mapped + post-mapped Linked Art")]
        end
        subgraph EXTERNAL["External sources: aat, ulan, tgn, lcsh, lcnaf, wikidata, viaf, dnb, bnf, ..."]
            ext_dc[("datacache<br/>raw authority records")]
            ext_rc[("recordcache<br/>mapped + post-mapped, keyed by id and class")]
        end
        refq[("reference queue<br/>all_refs / done_refs")]
        idmap[("idmap<br/>member URI to YUID, YUID registry")]
        merged[("merged recordcache<br/>one record per YUID")]
    end

    %% --------------------------------------------------------------- artifacts
    subgraph ART["Artifacts: lux artifact (lux build's artifacts phase)"]
        direction TB
        subgraph GEN["Generators and copies: files in artifacts_dir"]
            g_getty["Getty SPARQL<br/>getty_replacement_uris, getty_differents,<br/>unidentified_people_ulan"]
            g_wd["Wikidata SPARQL<br/>type_overrides, wikidata_differents,<br/>wikidata_source_differents,<br/>wikidata_merged"]
            g_sheet["google_sheets<br/>Same As, Different From, Fixes,<br/>Replacements, Parenthetical Places"]
            g_dl["Downloads<br/>dnb_mappings, bnf_links, ils_ycba_links"]
            g_ai["ai_links<br/>pulled from chai"]
            g_copy["yul_wiki_recon<br/>CSV kept in the repository"]
            g_dc["From datacaches<br/>place_parentheticals, periods_by_name"]
        end
        subgraph IDX["Source indexes"]
            loadrows[("load-fed index rows<br/>wikidata, viaf reconcile_id")]
            g_idx["source.reconcile_label<br/>source.reconcile_id"]
            st_idx[("index LMDBs<br/>indexes_dir/artifacts")]
        end
        subgraph STORES["Compiled stores: LMDB in indexes_dir/artifacts"]
            st_ej[("entity_judgments<br/>replace, drop, retype a URI")]
            st_rt[("rule_tables<br/>parenthetical places, periods, YCBA links")]
            st_rf[("record_fixes<br/>DELETE, UPDATE, APPEND, UNLINK")]
            st_pairs[("pairs<br/>sameAs / differentFrom")]
        end
    end

    %% ------------------------------------------------------------------- build
    subgraph BUILD["lux build: clear, artifacts, reconcile, identify, merge, portal, export"]
        direction TB
        clear["clear (--clear only)<br/>record caches, reference queue, new token"]
        subgraph RECON["reconcile"]
            direction TB
            acquire["acquire<br/>the stored recordcache row; else map the datacache row;<br/>else fetch it online into the datacache"]
            mapping["map + post_mapping<br/>fix_links, trash_different_from,<br/>entity judgments, rules, record fixes"]
            reconcile["reconcile<br/>each source's reconciler, then the global one<br/>(post_reconcile: no-op, nothing stored)"]
            walk["walk_refs<br/>queue every referenced URI within max_distance"]
            refs_pass["references pass<br/>claim from the queue, acquire, reconcile"]
            assertions[("assertions-n.tsv<br/>temp_dir")]
        end
        subgraph IDENT["identify"]
            direction TB
            identify["identify<br/>sort assertions, cluster, keep different-from apart,<br/>assign YUIDs, presence"]
            metatypes["metatypes, write-refs<br/>metatypes-n.json, reference_uris.txt"]
        end
        subgraph MERGE["merge"]
            direction TB
            reid["reidentify<br/>URIs to YUIDs; equivalents = the cluster's members"]
            mrg["merge the cluster's members<br/>pre_merge_fixes, merge order, 100-member cap"]
            final["final transform<br/>Cleaner, record fixes by YUID"]
            mrefs["merge-refs<br/>referenced entities with no internal record"]
        end
        portal["portal<br/>tag merged records reachable from portal sources"]
        export["export<br/>MarkLogic mapper / QLever mapper,<br/>transformed as read, nothing stored"]
    end

    %% ----------------------------------------------------------------- outputs
    subgraph OUT["Outputs"]
        direction LR
        ml_files[("MarkLogic JSONL<br/>exports_dir")]
        nt_files[("N-Triples<br/>nt_dir")]
        lmdb_dist[("LMDB distribution stores<br/>distribution_dir")]
        marklogic["MarkLogic<br/>loaded with MLCP"]
        qlever["QLever"]
    end

    %% ============================================================ edges: in
    dump_sites --> download --> dumps --> load
    load --> int_dc
    load --> ext_dc
    load -- "rows as it reads" --> loadrows
    yale_as --> harvest
    getty_as --> harvest
    harvest -- "creates and updates" --> int_dc
    harvest -- "creates and updates" --> ext_dc
    harvest -- "creates, updates, deletes" --> changes
    record_apis --> refetch --> ext_dc
    record_apis -- "fetch on demand" --> acquire

    %% ====================================================== edges: artifacts
    sparql_eps --> g_getty
    sparql_eps --> g_wd
    gsheet --> g_sheet
    chai --> g_ai
    dump_sites --> g_dl
    ycba_s3 --> g_dl
    int_dc --> g_dc
    ext_dc --> g_dc
    ext_dc --> g_idx
    loadrows --> g_idx
    g_idx --> st_idx
    st_idx -. "LCNAF / LCSH labels" .-> g_dc

    g_getty --> st_ej
    g_wd --> st_ej
    g_sheet --> st_ej
    g_sheet --> st_rf
    g_sheet --> st_rt
    g_sheet --> st_pairs
    g_getty --> st_pairs
    g_wd --> st_pairs
    g_dl --> st_pairs
    g_dl --> st_rt
    g_ai --> st_pairs
    g_copy --> st_pairs
    g_dc --> st_rt
    g_dc --> st_pairs

    %% ========================================================== edges: build
    clear --> acquire
    int_dc --> acquire
    ext_dc --> acquire
    int_rc -. "stored row, if any" .-> acquire
    ext_rc -. "stored row, if any" .-> acquire
    acquire --> mapping
    st_ej -.-> mapping
    st_rt -.-> mapping
    st_rf -.-> mapping
    st_pairs -. "different-from" .-> mapping
    mapping -- "stored" --> int_rc
    mapping -- "stored" --> ext_rc
    mapping --> reconcile
    st_idx -.-> reconcile
    st_pairs -.-> reconcile
    reconcile --> walk --> refq
    refq --> refs_pass --> acquire
    reconcile --> assertions

    assertions --> identify
    st_pairs -. "different-from" .-> identify
    identify --> idmap
    identify --> metatypes
    refq --> metatypes

    int_rc --> reid
    idmap -.-> reid
    reid --> mrg
    ext_rc -- "the cluster's members" --> mrg
    mrg --> final
    st_rf -.-> final
    final --> merged
    metatypes --> mrefs
    ext_rc --> mrefs
    idmap -.-> mrefs
    mrefs --> merged

    int_rc -. "portal sources' records" .-> portal
    idmap -. "their YUIDs" .-> portal
    portal -- "change tags" --> merged

    merged --> export
    export --> ml_files --> marklogic
    export --> nt_files --> qlever
    export --> lmdb_dist

    %% ================================================================= style
    classDef store fill:#eef3fb,stroke:#4a6fa5,color:#1b2a41
    classDef step fill:#fdf6e3,stroke:#b58900,color:#3b2f00
    classDef outside fill:#f3f3f3,stroke:#888,color:#222
    classDef unused fill:#fbeaea,stroke:#b04a4a,color:#5a1e1e,stroke-dasharray: 4 3

    class int_dc,int_rc,ext_dc,ext_rc,refq,idmap,merged,dumps,loadrows,st_idx,st_ej,st_rt,st_rf,st_pairs,assertions,ml_files,nt_files,lmdb_dist store
    class download,load,harvest,refetch,clear,acquire,mapping,reconcile,walk,refs_pass,identify,metatypes,reid,mrg,final,mrefs,portal,export,g_getty,g_wd,g_sheet,g_dl,g_ai,g_copy,g_dc,g_idx step
    class yale_as,getty_as,dump_sites,record_apis,sparql_eps,gsheet,chai,ycba_s3,marklogic,qlever outside
    class changes store
```

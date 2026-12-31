# openstreetmap_h3
OSM planet dump high performance data loader. Transform OpenStreetMap World/Region PBF dump into partitioned by [H3 regions](https://h3geo.org) PostGIS pgsnapshot (lossless) OSM schema representation and/or into ArrowIPC/Parquet dumps [with schema](https://github.com/igor-suhorukov/openstreetmap_h3/tree/master/src/main/resources/schema). Use `-pg_table_am` to select the PostgreSQL table access method for spatial partitions, for example `vexec_parquet`.

More details in [blog posts](https://habr.com/en/post/717408)...

![image](https://user-images.githubusercontent.com/10332206/217207435-0ee000c0-d66c-4c99-9fe2-71dfaf5e5396.png)

![image](https://user-images.githubusercontent.com/10332206/219882376-6cfa3de7-697e-4e22-8d83-6dd0495d79db.png)

## Run in Docker

Use `v1.3.0` to convert the PBF and `v1.3.0-postgis` to import the generated files into
PostgreSQL 19 with PostGIS 3.7, H3 and MobilityDB.

```bash
docker pull ghcr.io/igor-suhorukov/openstreetmap_h3:v1.3.0
docker pull ghcr.io/igor-suhorukov/openstreetmap_h3:v1.3.0-postgis

wget https://download.geofabrik.de/europe/cyprus-latest.osm.pbf
docker run --rm -v "$PWD:/work" -w /work \
  ghcr.io/igor-suhorukov/openstreetmap_h3:v1.3.0 \
  -source_pbf /work/cyprus-latest.osm.pbf -result_in_tsv true
```

On first startup with an empty data directory, the database imports the files mounted at
`/input` into `osmworld`. For a JDBC load, start the database without this mount.

```bash
docker run --name postgis19-cyprus --memory=12g --memory-swap=12g --memory-swappiness 0 --shm-size=1g \
  -v "$PWD/database:/var/lib/postgresql" -v "$PWD/cyprus-latest_loc_ways:/input:ro" \
  -e POSTGRES_PASSWORD=osmworld -d -p 5432:5432 \
  ghcr.io/igor-suhorukov/openstreetmap_h3:v1.3.0-postgis \
  -c checkpoint_timeout='15 min' -c checkpoint_completion_target=0.9 -c shared_buffers='4096 MB' \
  -c wal_buffers=-1 -c bgwriter_delay=200ms -c bgwriter_lru_maxpages=100 -c bgwriter_lru_multiplier=2.0 \
  -c bgwriter_flush_after=0 -c max_wal_size='32768 MB' -c min_wal_size='16384 MB'
```

## Build and run in JVM:
Maven modules: `extension-api` (extension points), `loader` (the loader jar
`loader/target/osm-to-pgsnapshot-schema-ng-1.0-SNAPSHOT.jar`) and `poi-organicmaps` (an extension jar, see [Extensions](#extensions)).
``` bash
git clone --branch v1.3.0 https://github.com/igor-suhorukov/openstreetmap_h3.git
cd openstreetmap_h3
mvn install
[INFO] Scanning for projects...
[INFO] 
[INFO] -------< com.github.igor-suhorukov:osm-to-pgsnapshot-schema-ng >--------
[INFO] Building osm-to-pgsnapshot-schema-ng 1.0-SNAPSHOT
[INFO] --------------------------------[ jar ]---------------------------------
[INFO] 
[INFO] --- maven-resources-plugin:2.6:resources (default-resources) @ osm-to-pgsnapshot-schema-ng ---
[WARNING] Using platform encoding (UTF-8 actually) to copy filtered resources, i.e. build is platform dependent!
[INFO] Copying 12 resources
[INFO] 
[INFO] --- maven-compiler-plugin:3.1:compile (default-compile) @ osm-to-pgsnapshot-schema-ng ---
[INFO] Changes detected - recompiling the module!
[WARNING] File encoding has not been set, using platform encoding UTF-8, i.e. build is platform dependent!
[INFO] Compiling 24 source files to /home/acc/dev/projects/oss_contrib/openstreetmap_h3/target/classes
[INFO] 
[INFO] --- maven-resources-plugin:2.6:testResources (default-testResources) @ osm-to-pgsnapshot-schema-ng ---
[WARNING] Using platform encoding (UTF-8 actually) to copy filtered resources, i.e. build is platform dependent!
[INFO] skip non existing resourceDirectory /home/acc/dev/projects/oss_contrib/openstreetmap_h3/src/test/resources
[INFO] 
[INFO] --- maven-compiler-plugin:3.1:testCompile (default-testCompile) @ osm-to-pgsnapshot-schema-ng ---
[INFO] No sources to compile
[INFO] 
[INFO] --- maven-surefire-plugin:2.12.4:test (default-test) @ osm-to-pgsnapshot-schema-ng ---
[INFO] No tests to run.
[INFO] 
[INFO] --- maven-jar-plugin:2.4:jar (default-jar) @ osm-to-pgsnapshot-schema-ng ---
[INFO] Building jar: /home/acc/dev/projects/oss_contrib/openstreetmap_h3/target/osm-to-pgsnapshot-schema-ng-1.0-SNAPSHOT.jar
[INFO] 
[INFO] --- spring-boot-maven-plugin:2.7.3:repackage (default) @ osm-to-pgsnapshot-schema-ng ---
[INFO] Layout: ZIP
[INFO] Replacing main artifact with repackaged archive
[INFO] 
[INFO] --- maven-install-plugin:2.4:install (default-install) @ osm-to-pgsnapshot-schema-ng ---
[INFO] Installing /home/acc/dev/projects/oss_contrib/openstreetmap_h3/target/osm-to-pgsnapshot-schema-ng-1.0-SNAPSHOT.jar to /home/acc/.m2/repository/com/github/igor-suhorukov/osm-to-pgsnapshot-schema-ng/1.0-SNAPSHOT/osm-to-pgsnapshot-schema-ng-1.0-SNAPSHOT.jar
[INFO] Installing /home/acc/dev/projects/oss_contrib/openstreetmap_h3/pom.xml to /home/acc/.m2/repository/com/github/igor-suhorukov/osm-to-pgsnapshot-schema-ng/1.0-SNAPSHOT/osm-to-pgsnapshot-schema-ng-1.0-SNAPSHOT.pom
[INFO] ------------------------------------------------------------------------
[INFO] BUILD SUCCESS
[INFO] ------------------------------------------------------------------------
[INFO] Total time:  29.592 s
[INFO] Finished at: 2023-01-29T11:47:33+03:00
[INFO] ------------------------------------------------------------------------

```

## Stream a PBF over HTTP or HTTPS

Pass a URL to `-source_pbf` in place of the local filename. With the JAR, use `-osmium_docker false`
if you have `/usr/bin/osmium`, `curl` and CA certificates installed.

```bash
java -jar loader/target/osm-to-pgsnapshot-schema-ng-1.0-SNAPSHOT.jar \
  -osmium_docker false \
  -source_pbf 'https://download.geofabrik.de/europe/cyprus-latest.osm.pbf'
```

For Arrow or Parquet export on Java 21, add `--add-opens=java.base/java.nio=ALL-UNNAMED` before `-jar`.

To stream with the published loader image, run this command in a writable directory.

```bash
docker run --rm -v "$PWD:/work" -w /work ghcr.io/igor-suhorukov/openstreetmap_h3:v1.3.0 \
  -source_pbf 'https://download.geofabrik.de/europe/cyprus-latest.osm.pbf'
```

Both examples write `cyprus-latest_loc_ways/` in the working directory. Output names and import metadata use
the original URL's filename without query parameters. Local file input still writes results next to the PBF.

When the JAR runs osmium in Docker (the default), it looks for `openstreetmap_h3:latest` to read remote
files with curl and HTTPS certificates. The URL must be reachable from both the JVM and the container.
Tag the published loader image locally before running the JAR.

```bash
docker pull ghcr.io/igor-suhorukov/openstreetmap_h3:v1.3.0
docker tag ghcr.io/igor-suhorukov/openstreetmap_h3:v1.3.0 openstreetmap_h3:latest
```

The loader never saves a full copy of the remote PBF. It reads the header and resolves redirects, then osmium
reopens the URL for each pass. A default TSV load normally makes **four full reads**, two for way locations and
two for multipolygons. Use `-parallel_multipolygon_export false` to run them sequentially. Arrow, Parquet and
initial JDBC loads sample blocks during a full sequential read of the first response. Administrative boundaries
and updates may require additional passes and still use temporary files for extracted subsets.
For remote updates, any nonzero exit from `osmium getid` stops the update because missing objects and failed
downloads can return the same status.

Prefer a dated snapshot for long runs. The server must allow repeated GET requests for the same data. When
available, the loader sends a strong ETag in `If-Match` or a modification date in `If-Unmodified-Since` on
subsequent reads. Signed URLs must stay valid for the whole run and may be visible in process arguments.

## Usage details:
```
~/dev/projects/oss_contrib/openstreetmap_h3$ java -jar loader/target/osm-to-pgsnapshot-schema-ng-1.0-SNAPSHOT.jar
The following option is required: [-source_pbf]
Usage: <main class> [options]
  Options:
  * -source_pbf
      Local path or HTTP(S) URL of an OpenStreetMap PBF. Remote input is streamed on each pass
    -collect_only_statistics
      Collect only statistics from data - partition distribution
      Default: false
    -data_partition_ratio
      Filling ratio from maximum size of partition. This parameter change 
      PostgreSQL partitions count
      Default: 0.48
    -help, --help
      Information about command line parameters
    -parallel_multipolygon_export
      Run osmium multipolygon export concurrently with data processing. Use 
      'false' when memory is not enough for the second osmium node location 
      index
      Default: true
    -parquet_compression
      Compression of Parquet files: ZSTD (default), LZ4 (written as the 
      Parquet LZ4_RAW codec) or SNAPPY. Requires -arrow_format PARQUET
      Possible Values: [ZSTD, LZ4, SNAPPY]
    -pg_jdbc_url
      Load data straight into PostgreSQL by JDBC COPY streams without TSV 
      files and import scripts, e.g. 
      jdbc:postgresql://localhost:5432/osmworld?user=postgres. The database 
      must exist. The password is taken from the URL, ~/.pgpass or the 
      PGPASSWORD environment variable
    -pg_script_count
      Script count for PostgreSQL parallel COPY, or COPY connection count with 
      -pg_jdbc_url
      Default: 4
    -pg_table_am
      PostgreSQL table access method for nodes, ways and multipolygon partitions
    -pg_table_am_extension
      Create this extension in the target database before using -pg_table_am
    -preserve_all_nodes
      Preserve all nodes information in case of 'true' or only nodes with tags 
      or referenced from relations in other case
      Default: false
    -arrow_format
      In case of not null parameter save Arrow data serialization: ARROW_IPC 
      or PARQUET
      Possible Values: [PARQUET, ARROW_IPC]
    -arrow_ipc_compression
      Compression of Arrow IPC files: NONE (default) or ZSTD. Readers need 
      ZSTD support of the Arrow IPC format, e.g. arrow-compression in Arrow 
      Java. Requires -arrow_format ARROW_IPC
      Possible Values: [ZSTD, NONE]
    -geoparquet_version
      Way line geometry in Parquet files: V1 - WKB with GeoParquet 1.0.0 
      metadata (default), BOTH - GeoParquet 1.0.0 metadata and the Parquet 
      GEOMETRY type, V2 - GeoParquet 2.0.0 metadata and the Parquet GEOMETRY 
      type, BLOB - WKB without GeoParquet metadata. Requires -arrow_format 
      PARQUET
      Possible Values: [V1, BOTH, V2, BLOB]
    -result_in_tsv
      Save result data in TabSeparatedValue format for PostgreSQL COPY
      Default: true
    -scale_approx_calc
      Approximate scale calculation. Value 'false' - distance in meter
      Default: false
    -skip_buildings
      Skip any ways with 'building' tag
      Default: false
    -skip_highway
      Skip any ways with 'highway' tag
      Default: false
    -spill_compression
      Compression of the intermediate Arrow IPC files that collect rows per H3 
      cell before partition files are written: ZSTD (default) or NONE. NONE is 
      a little faster and takes about twice the disk space. Requires 
      -arrow_format 
      Possible Values: [ZSTD, NONE]
    -spill_zstd_level
      ZSTD level of the intermediate Arrow IPC files, from -131072 (fastest) 
      to 22 (smallest), default 1. Requires -spill_compression ZSTD
    -updatable
      Store object versions, line geometry hashes, id indexes and the import 
      journal, so the database can be updated later with -update
      Default: false
    -update
      Update a database loaded with -updatable from a newer PBF: only new, 
      changed and deleted objects are written. Requires -pg_jdbc_url
      Default: false
    -admin_units
      Build the directory of administrative units (boundary=administrative 
      relations with admin_level) from the PBF and write the column 
      admin_units bigint[] with the ids of the leaf units of buildings, POIs, 
      address points, stops and platforms, parking, toilets, ATMs, fuel 
      stations, protected areas and places. Works with TSV files, 
      -arrow_format and -pg_jdbc_url
      Default: false
    -admin_unit_shares
      Also write the column admin_unit_shares real[] with the shares of the 
      object in the units of admin_units. Requires -admin_units
      Default: false
    -admin_units_cache
      Directory that keeps the built admin unit directory between loads; it 
      is reused while the boundaries and the directory parameters stay the 
      same. Requires -admin_units
    -admin_units_export
      Directory for the admin unit directory without other data: 
      admin_units.jsonl, admin_units.geojsonl, admin_regions.geojsonl, 
      admin_units.parquet, admin_regions.parquet and admin_units_state.json. 
      Requires -admin_units
    -admin_units_only
      Only build and export the admin unit directory, without nodes, ways and 
      multipolygons. Requires -admin_units and -admin_units_export
      Default: false
    -min_area_m2
      Minimal area of an object piece in a unit, square meters, default 10000. 
      Requires -admin_units
    -min_length_m
      Minimal length of a line piece in a unit, meters, default 100. Requires 
      -admin_units
    -min_share
      A unit is kept for an area or line if the object share in it is at 
      least this value (default 0.01) or the piece is at least -min_area_m2 or 
      -min_length_m. Requires -admin_units
    -name_lang
      Comma separated order of languages for the admin unit name: 
      name:<language> for each language, 'name' for the plain name tag; 
      default name,en. Requires -admin_units
    -parent_share
      Minimal share of the unit area inside its geometric parent, default 0.9. 
      Requires -admin_units
    -subarea_share
      Minimal share of the unit area inside the parent of its subarea link, 
      default 0.5. Requires -admin_units
    -worker_threads
      Worker threads count for data processing
      Default: 4
```

### Extensions

Extensions add tags to nodes, ways and relations. An extension implements
`com.github.isuhorukov.osm.pgsnapshot.extension.TagExtension` from the `extension-api` module and is registered in
`META-INF/services/com.github.isuhorukov.osm.pgsnapshot.extension.TagExtension` of its jar. The loader finds extension jars
on `loader.path`, an extension also adds its own command line options. Without extension jars the loader works as before.
Tags with keys from `multipolygonTagKeys()` are added to multipolygons as well: the loader passes the extension a relation
with the tags of the multipolygon from the osmium export (osmium drops the `type` tag) in every output mode.
``` bash
java -Dloader.path=poi-organicmaps/target/osm-to-pgsnapshot-poi-organicmaps-1.0-SNAPSHOT.jar \
     -jar loader/target/osm-to-pgsnapshot-schema-ng-1.0-SNAPSHOT.jar -source_pbf thailand-latest.osm.pbf \
     -poi_mapping_dir ~/dev/projects/organicmaps/data
```
`loader.path` also accepts a directory with jars, the Docker image has extensions in `/plugins` (`LOADER_PATH=/plugins`).
Options of an extension are unknown without its jar: the loader prints a hint about `loader.path` and exits with code 2,
as for any invalid command line.

### POI types by Organic Maps rules (poi-organicmaps extension)

With `-poi_mapping_dir /path/to/organicmaps/data` (a checkout of [Organic Maps](https://github.com/organicmaps/organicmaps))
nodes, ways and relations that Organic Maps treats as POI get two additional tags with PostgreSQL array values:
`is.poi` with Organic Maps types and `is.poi_category` with categories displayed in its search and categories of the project rules below.
Every POI type has a category except `emergency-emergency_ward_entrance`.
Multipolygons get these tags too, also in `-arrow_format` files.
```
"amenity"=>"cafe", "shop"=>"bakery", "is.poi"=>"{amenity-cafe,shop-bakery}", "is.poi_category"=>"{category_eat,category_food}"
```
Types are matched as in the Organic Maps generator (`replaced_tags.txt`, `mapcss-mapping.csv`, the longest types),
a type is a POI when it belongs to the POI classes of `IsPoiChecker` and has an entry in `categories.txt`.
Unlike the generator, a value with `;` such as `tourism=museum;gallery` is matched by each of its parts.
Project adjustments, like street furniture exclusions, are in
`poi-organicmaps/src/main/resources/com/github/isuhorukov/osm/pgsnapshot/poi/organicmaps_poi_rules.txt`:
`+<type> [category ...] [!category ...] [key=value;value ...]` makes a type a POI (`!category` drops that category of Organic Maps,
as `amenity-ferry_terminal` has `category_sea_transport` instead of `category_transport`), `-<type>` removes it and the other types of the object
with the same two first levels, except the types included by a `+` rule below that `-` rule, and
`-<type> key=value;value` removes the type and its subtypes for objects with the tag, stronger than any `+` rule
(`key=*` matches any value, several rules of one type are alternatives).
Tags that Organic Maps does not map to a type are added in `organicmaps_poi_mapping.csv` of the same directory,
in the format of `mapcss-mapping.csv`, and names of project types in `organicmaps_poi_type_names.txt`.
The catalog of POI types with English, Russian and Thai names is loaded into the `om_poi_type` table.
```sql
select id, (tags->'is.poi')::text[] om_types, (tags->'is.poi_category')::text[] om_categories
from nodes where tags ? 'is.poi' and 'category_transport' = any ((tags->'is.poi_category')::text[]);
```


## Run:
```

~/dev/projects/oss_contrib/openstreetmap_h3$ java -jar loader/target/osm-to-pgsnapshot-schema-ng-1.0-SNAPSHOT.jar -source_pbf /home/acc/dev/map/thailand/thailand-latest.osm.pbf

[ 0:00] Started osmium add-locations-to-ways
[ 0:00]   osmium version 1.14.0
[ 0:00]   libosmium version 2.18.0
[ 0:00] Command line options and default settings:
[ 0:00]   input options:
[ 0:00]     file names: 
[ 0:00]       thailand-latest.osm.pbf
[ 0:00]     file format: 
[ 0:00]   output options:
[ 0:00]     file name: thailand-latest_loc_ways.pbf
[ 0:00]     file format: pbf,pbf_compression=none
[ 0:00]     generator: osmium/1.14.0
[ 0:00]     overwrite: no
[ 0:00]     fsync: no
[ 0:00]   other options:
[ 0:00]     index type (for positive ids): sparse_mem_array
[ 0:00]     index type (for negative ids): flex_mem
[ 0:00]     keep untagged nodes: no
[ 0:00]     keep nodes that are relation members: yes
[ 0:00] 
[ 0:00] Getting all nodes referenced from relations...
[ 0:01] Found 7508 nodes referenced from relations.
[ 0:01] Copying input file 'thailand-latest.osm.pbf'...
[ 0:13] About 540 MBytes used for node location index (in main memory or on disk).
[ 0:13] Peak memory used: 2152 MBytes
[ 0:13] Done.

0
566  time 89572
diff between total and processing 45908
total thread time 358078
total processing time 312170
total save time 9689
total waiting for save time 23255
thread max time 2482
processing max time 2065
nodes 382390
ways 4117237
relations 18317
relation members 191294
multipolygon count 6995
0	[-32768,25648)	67392403	58416
1	[25648,25728)	46338970	80
2	[25728,25744)	87393905	16
3	[25744,25760)	41088683	16
4	[25760,25768)	204997591	8
5	[25768,25880)	78535020	112
6	[25880,25992)	41090100	112
7	[25992,26000)	84484353	8
8	[26000,26008)	17026978	8
9	[26008,26016)	135197249	8
10	[26016,32695)	223367	6679
11 0 73.06987445454546

[ 0:00] Started osmium export
[ 0:00]   osmium version 1.14.0
[ 0:00]   libosmium version 2.18.0
[ 0:00] Command line options and default settings:
[ 0:00]   input options:
[ 0:00]     file name: thailand-latest.osm.pbf
[ 0:00]     file format: 
[ 0:00]   output options:
[ 0:00]     file name: thailand-latest_loc_ways/multipolygon/source.tsv
[ 0:00]     file format: pg
[ 0:00]     overwrite: no
[ 0:00]     fsync: yes
[ 0:00]   attributes:
[ 0:00]     type:      @type
[ 0:00]     id:        @id
[ 0:00]     version:   (omitted)
[ 0:00]     changeset: (omitted)
[ 0:00]     timestamp: (omitted)
[ 0:00]     uid:       (omitted)
[ 0:00]     user:      (omitted)
[ 0:00]     way_nodes: (omitted)
[ 0:00]   output format options:
[ 0:00]     tags_type = hstore
[ 0:00]   linear tags: none
[ 0:00]   area tags:   one of the following:
[ 0:00]     @type=relation
[ 0:00]   other options:
[ 0:00]     index type: sparse_mem_array
[ 0:00]     add unique IDs: no
[ 0:00]     keep untagged features: no
[ 0:00] 
[ 0:00] Create table with something like this:
[ 0:00] CREATE EXTENSION IF NOT EXISTS hstore;
[ 0:00] CREATE TABLE osmdata (
[ 0:00]     geom      GEOMETRY, -- or GEOGRAPHY
[ 0:00]     osm_type  TEXT,
[ 0:00]     osm_id    BIGINT,
[ 0:00]     tags      hstore
[ 0:00] );
[ 0:00] Then load data with something like this:
[ 0:00] \copy osmdata FROM 'thailand-latest_loc_ways/multipolygon/source.tsv'
[ 0:00] 
[ 0:00] First pass (of two) through input file (reading relations)...
[ 0:01] First pass done.
[ 0:01] Second pass (of two) through input file...
Geometry error: Could not build area geometry
Geometry error: Could not build area geometry
Geometry error: Could not build area geometry
Geometry error: Could not build area geometry
Geometry error: Could not build area geometry
Geometry error: Could not build area geometry
Geometry error: Could not build area geometry
Geometry error: Could not build area geometry
Geometry error: Could not build area geometry
[ 0:20] About 540 MBytes used for node location index (in main memory or on disk).
[ 0:20] Second pass done.
[ 0:20] Wrote 156178 features.
[ 0:20] Encountered 9 errors.
[ 0:20] Peak memory used: 2134 MBytes
[ 0:20] Done.

cat /home/acc/dev/map/thailand/thailand-latest_loc_ways/multipolygon/source.tsv | grep $'\trelation\t' | split -l 1749 - /home/acc/dev/map/thailand/thailand-latest_loc_ways/multipolygon/multipolygon_

```

![image](https://user-images.githubusercontent.com/10332206/215318316-300e4ff0-167b-4250-9771-a39917f1e550.png)

```
~/dev/map/thailand/thailand-latest_loc_ways$ tree
.
├── import_related_metadata
│   ├── osm_file_block_content.tsv
│   ├── osm_file_block.tsv
│   └── osm_file_statistics.tsv
├── multipolygon
│   ├── multipolygon_aa
│   ├── multipolygon_ab
│   ├── multipolygon_ac
│   ├── multipolygon_ad
│   └── multipolygon_ae
├── nodes
│   ├── 16713.tsv
│   ├── 16717.tsv
│   ├── 16744.tsv
│   ├── 16745.tsv
│   ├── 16747.tsv
│   ├── 16748.tsv
│   ├── 16749.tsv
│   ├── 25600.tsv
│   ├── 25601.tsv
│   ├── 25606.tsv
│   ├── 25620.tsv
│   ├── 25622.tsv
│   ├── 25632.tsv
│   ├── 25634.tsv
│   ├── 25636.tsv
│   ├── 25638.tsv
│   ├── 25648.tsv
│   ├── 25649.tsv
│   ├── 25650.tsv
│   ├── 25651.tsv
│   ├── 25652.tsv
│   ├── 25653.tsv
│   ├── 25654.tsv
│   ├── 25728.tsv
│   ├── 25729.tsv
│   ├── 25730.tsv
│   ├── 25731.tsv
│   ├── 25732.tsv
│   ├── 25733.tsv
│   ├── 25734.tsv
│   ├── 25744.tsv
│   ├── 25745.tsv
│   ├── 25748.tsv
│   ├── 25749.tsv
│   ├── 25756.tsv
│   ├── 25760.tsv
│   ├── 25761.tsv
│   ├── 25762.tsv
│   ├── 25763.tsv
│   ├── 25764.tsv
│   ├── 25765.tsv
│   ├── 25766.tsv
│   ├── 25774.tsv
│   ├── 25776.tsv
│   ├── 25777.tsv
│   ├── 25778.tsv
│   ├── 25779.tsv
│   ├── 25780.tsv
│   ├── 25781.tsv
│   ├── 25782.tsv
│   ├── 25873.tsv
│   ├── 25880.tsv
│   ├── 25881.tsv
│   ├── 25882.tsv
│   ├── 25883.tsv
│   ├── 25884.tsv
│   ├── 25885.tsv
│   ├── 25886.tsv
│   ├── 25985.tsv
│   ├── 25989.tsv
│   ├── 25992.tsv
│   ├── 25993.tsv
│   ├── 25994.tsv
│   ├── 25995.tsv
│   ├── 25996.tsv
│   ├── 25998.tsv
│   ├── 26000.tsv
│   ├── 26001.tsv
│   ├── 26003.tsv
│   ├── 26008.tsv
│   ├── 26009.tsv
│   ├── 26010.tsv
│   ├── 26011.tsv
│   ├── 26012.tsv
│   ├── 26013.tsv
│   ├── 26014.tsv
│   ├── 26019.tsv
│   ├── 26026.tsv
│   ├── 26029.tsv
│   └── 26030.tsv
├── relations
│   ├── 00000.tsv
│   └── 00001.tsv
├── sql
│   ├── nodes_import_000.sql
│   ├── nodes_import_001.sql
│   ├── nodes_import_002.sql
│   ├── nodes_import_003.sql
│   ├── relations_import.sql
│   ├── ways_32767_import.sql
│   ├── ways_import_000.sql
│   ├── ways_import_001.sql
│   ├── ways_import_002.sql
│   ├── ways_import_003.sql
│   ├── y_multipoly_aa.sql
│   ├── y_multipoly_ab.sql
│   ├── y_multipoly_ac.sql
│   ├── y_multipoly_ad.sql
│   └── y_multipoly_ae.sql
├── sql_finalize
│   ├── multipolygon_import.sql
│   ├── nodes_analyze.sql
│   └── ways_default_partition.sql
├── static
│   ├── database_after_init.sql
│   ├── database_init.sql
│   ├── h3_poly.tsv.gz
│   ├── multipolygon.sql
│   ├── multipolygon_tables.sql
│   └── osmium_export.json
└── ways
    ├── 16717.tsv
    ├── 16744.tsv
    ├── 16745.tsv
    ├── 16747.tsv
    ├── 16748.tsv
    ├── 16749.tsv
    ├── 25620.tsv
    ├── 25622.tsv
    ├── 25634.tsv
    ├── 25638.tsv
    ├── 25648.tsv
    ├── 25649.tsv
    ├── 25650.tsv
    ├── 25651.tsv
    ├── 25652.tsv
    ├── 25653.tsv
    ├── 25654.tsv
    ├── 25728.tsv
    ├── 25729.tsv
    ├── 25730.tsv
    ├── 25731.tsv
    ├── 25732.tsv
    ├── 25733.tsv
    ├── 25734.tsv
    ├── 25744.tsv
    ├── 25745.tsv
    ├── 25748.tsv
    ├── 25749.tsv
    ├── 25756.tsv
    ├── 25760.tsv
    ├── 25761.tsv
    ├── 25762.tsv
    ├── 25763.tsv
    ├── 25764.tsv
    ├── 25765.tsv
    ├── 25766.tsv
    ├── 25774.tsv
    ├── 25776.tsv
    ├── 25777.tsv
    ├── 25778.tsv
    ├── 25779.tsv
    ├── 25780.tsv
    ├── 25781.tsv
    ├── 25782.tsv
    ├── 25873.tsv
    ├── 25880.tsv
    ├── 25881.tsv
    ├── 25882.tsv
    ├── 25883.tsv
    ├── 25884.tsv
    ├── 25886.tsv
    ├── 25984.tsv
    ├── 25985.tsv
    ├── 25989.tsv
    ├── 25992.tsv
    ├── 25993.tsv
    ├── 25994.tsv
    ├── 25995.tsv
    ├── 25996.tsv
    ├── 25998.tsv
    ├── 26000.tsv
    ├── 26001.tsv
    ├── 26003.tsv
    ├── 26008.tsv
    ├── 26009.tsv
    ├── 26010.tsv
    ├── 26011.tsv
    ├── 26012.tsv
    ├── 26013.tsv
    ├── 26014.tsv
    ├── 26017.tsv
    ├── 26019.tsv
    ├── 26026.tsv
    ├── 26030.tsv
    └── 32767.tsv

8 directories, 189 files
```

## Run PostGIS and import data:
The PostGIS image imports the data in four steps: `static/database_init.sql`, then all `sql/*.sql`
scripts in parallel (nodes and ways partitions balanced by size, relations, ways crossing H3 cells, multipolygon parts),
then all `sql_finalize/*.sql` scripts in parallel (multipolygons, the default ways partition, statistics) and finally
`static/database_after_init.sql`. By default, heap partitions are loaded with `COPY ... FREEZE`, so a fresh database needs no vacuum to
freeze or mark pages all-visible. Use matching release tags for the loader and database images. For a one-time import
`-c wal_level=minimal -c max_wal_senders=0` lets `COPY` skip WAL for the tables created in the same transaction.

Every load (here and with `-pg_jdbc_url`) creates the unique indexes `idx_nodes_id (id, h3_3)`,
`idx_ways_id (id, h3_3)` and `idx_multipolygon_id_h3_3 (id, h3_3)`. A unique index of a partitioned table must contain
the partition key, so PostgreSQL can't create `UNIQUE (id)`; a foreign key of another table references `(id, h3_3)`:
`FOREIGN KEY (way_id, way_h3_3) REFERENCES ways (id, h3_3)`. The loader writes each object once, so `id` alone is
unique as well.

The loader computes `h3_3` and `h3_3_multi_regions` of multipolygons in Java in every mode: the H3 cells whose
boundaries the polygon intersects. Cell edges are densified along great circles every 5 km, as in `h3_3_bounds_complex`
(the algorithm of PostGIS `ST_Segmentize(geography, 5000)`), while the edges of the polygon stay straight in degrees. One
cell gives its id, several cells give 32767 and their sorted list in `h3_3_multi_regions`.

Run this from the directory containing `thailand-latest_loc_ways/` with a fresh data directory.

```bash
docker run --name postgis19-thailand --memory=12g --memory-swap=12g --memory-swappiness 0 --shm-size=1g \
  -v "$PWD/database/thailand:/var/lib/postgresql" -v "$PWD/thailand-latest_loc_ways:/input:ro" \
  -e POSTGRES_PASSWORD=osmworld -d -p 5432:5432 \
  ghcr.io/igor-suhorukov/openstreetmap_h3:v1.3.0-postgis \
  -c checkpoint_timeout='15 min' -c checkpoint_completion_target=0.9 -c shared_buffers='4096 MB' \
  -c wal_buffers=-1 -c bgwriter_delay=200ms -c bgwriter_lru_maxpages=100 -c bgwriter_lru_multiplier=2.0 \
  -c bgwriter_flush_after=0 -c max_wal_size='32768 MB' -c min_wal_size='16384 MB'

docker logs --tail 40 postgis19-thailand
```

Sample output from the original PostgreSQL 14 import follows.

```text
initdb: warning: enabling "trust" authentication for local connections
You can change this by editing pg_hba.conf or using the option -A, or
--auth-local and --auth-host, the next time you run initdb.
2023-01-29 10:22:09.841 UTC [1] LOG:  starting PostgreSQL 14.1 (Debian 14.1-1.pgdg110+1) on x86_64-pc-linux-gnu, compiled by gcc (Debian 10.2.1-6) 10.2.1 20210110, 64-bit
2023-01-29 10:22:09.841 UTC [1] LOG:  listening on IPv4 address "0.0.0.0", port 5432
2023-01-29 10:22:09.841 UTC [1] LOG:  listening on IPv6 address "::", port 5432
2023-01-29 10:22:09.847 UTC [1] LOG:  listening on Unix socket "/var/run/postgresql/.s.PGSQL.5432"
2023-01-29 10:22:09.855 UTC [163] LOG:  database system was shut down at 2023-01-29 10:22:08 UTC
2023-01-29 10:22:09.863 UTC [1] LOG:  database system is ready to accept connections
Time: 16.011 ms
ANALYZE
Time: 49.590 ms
CREATE TABLE
Time: 1.509 ms
COPY 1
Time: 1.110 ms
ANALYZE
Time: 1.167 ms
CREATE TABLE
Time: 1.284 ms
COPY 566
Time: 2.092 ms
ANALYZE
Time: 1.880 ms
CREATE TABLE
Time: 1.210 ms
COPY 17482
Time: 19.023 ms
ANALYZE
Time: 27.044 ms
SELECT 80
Time: 8.333 ms
ANALYZE
Time: 1.533 ms
SELECT 75
Time: 9.650 ms
ANALYZE
Time: 1.213 ms

2023-01-29 10:22:07.219 UTC [49] LOG:  received fast shutdown request
waiting for server to shut down....2023-01-29 10:22:07.222 UTC [49] LOG:  aborting any active transactions
2023-01-29 10:22:07.223 UTC [49] LOG:  background worker "logical replication launcher" (PID 56) exited with exit code 1
2023-01-29 10:22:07.392 UTC [51] LOG:  shutting down
..2023-01-29 10:22:09.631 UTC [49] LOG:  database system is shut down
 done
server stopped

PostgreSQL init process complete; ready for start up.

```

After the import finishes, connect to the database.

```bash
docker exec -it postgis19-thailand psql -U postgres -d osmworld
```

Sample session from the PostgreSQL 14 import.

```text
psql (14.1 (Debian 14.1-1.pgdg110+1))
Type "help" for help.

osmworld=# \d
                       List of relations
 Schema |          Name          |       Type        |  Owner   
--------+------------------------+-------------------+----------
 public | geography_columns      | view              | postgres
 public | geometry_columns       | view              | postgres
 public | h3_3_bounds_complex    | table             | postgres
 public | multipolygon           | partitioned table | postgres
 public | multipolygon_000       | table             | postgres
 public | multipolygon_001       | table             | postgres
 public | multipolygon_002       | table             | postgres
 public | multipolygon_003       | table             | postgres
 public | multipolygon_004       | table             | postgres
 public | multipolygon_005       | table             | postgres
 public | multipolygon_006       | table             | postgres
 public | multipolygon_007       | table             | postgres
 public | multipolygon_008       | table             | postgres
 public | multipolygon_009       | table             | postgres
 public | multipolygon_010       | table             | postgres
 public | multipolygon_32767     | table             | postgres
 public | nodes                  | partitioned table | postgres
 public | nodes_000              | table             | postgres
 public | nodes_001              | table             | postgres
 public | nodes_002              | table             | postgres
 public | nodes_003              | table             | postgres
 public | nodes_004              | table             | postgres
 public | nodes_005              | table             | postgres
 public | nodes_006              | table             | postgres
 public | nodes_007              | table             | postgres
 public | nodes_008              | table             | postgres
 public | nodes_009              | table             | postgres
 public | nodes_010              | table             | postgres
 public | osm_file_block         | table             | postgres
 public | osm_file_block_content | table             | postgres
 public | osm_file_statistics    | table             | postgres
 public | osm_stat_nodes_3_3     | table             | postgres
 public | osm_stat_ways_3_3      | table             | postgres
 public | relation_members       | table             | postgres
 public | relations              | table             | postgres
 public | spatial_ref_sys        | table             | postgres
 public | ways                   | partitioned table | postgres
 public | ways_000               | table             | postgres
 public | ways_001               | table             | postgres
 public | ways_002               | table             | postgres
 public | ways_003               | table             | postgres
 public | ways_004               | table             | postgres
 public | ways_005               | table             | postgres
 public | ways_006               | table             | postgres
 public | ways_007               | table             | postgres
 public | ways_008               | table             | postgres
 public | ways_009               | table             | postgres
 public | ways_010               | table             | postgres
 public | ways_32767             | table             | postgres
(49 rows)

osmworld=# explain select h3_3, count(*) from ways group by 1;
                                        QUERY PLAN                                         
-------------------------------------------------------------------------------------------
 Gather  (cost=34456.99..97465.64 rows=76 width=10)
   Workers Planned: 4
   ->  Parallel Append  (cost=33456.99..96458.04 rows=19 width=10)
         ->  HashAggregate  (cost=96457.88..96457.95 rows=7 width=10)
               Group Key: ways_4.h3_3
               ->  Seq Scan on ways_004 ways_4  (cost=0.00..90269.92 rows=1237592 width=2)
         ->  HashAggregate  (cost=60359.46..60359.53 rows=7 width=10)
               Group Key: ways_9.h3_3
               ->  Seq Scan on ways_009 ways_9  (cost=0.00..56666.64 rows=738564 width=2)
         ->  HashAggregate  (cost=39018.48..39018.54 rows=6 width=10)
               Group Key: ways_7.h3_3
               ->  Seq Scan on ways_007 ways_7  (cost=0.00..36567.32 rows=490232 width=2)
         ->  HashAggregate  (cost=33456.99..33457.06 rows=7 width=10)
               Group Key: ways_2.h3_3
               ->  Seq Scan on ways_002 ways_2  (cost=0.00..31580.66 rows=375266 width=2)
         ->  HashAggregate  (cost=30029.44..30029.53 rows=9 width=10)
               Group Key: ways_5.h3_3
               ->  Seq Scan on ways_005 ways_5  (cost=0.00..28346.96 rows=336496 width=2)
         ->  HashAggregate  (cost=26775.62..26775.72 rows=10 width=10)
               Group Key: ways.h3_3
               ->  Seq Scan on ways_000 ways  (cost=0.00..25251.75 rows=304775 width=2)
         ->  HashAggregate  (cost=19023.96..19024.03 rows=7 width=10)
               Group Key: ways_1.h3_3
               ->  Seq Scan on ways_001 ways_1  (cost=0.00..17901.97 rows=224397 width=2)
         ->  HashAggregate  (cost=15682.35..15682.43 rows=8 width=10)
               Group Key: ways_6.h3_3
               ->  Seq Scan on ways_006 ways_6  (cost=0.00..14803.23 rows=175823 width=2)
         ->  HashAggregate  (cost=13881.85..13881.90 rows=5 width=10)
               Group Key: ways_3.h3_3
               ->  Seq Scan on ways_003 ways_3  (cost=0.00..13173.90 rows=141590 width=2)
         ->  HashAggregate  (cost=6970.89..6970.92 rows=3 width=10)
               Group Key: ways_8.h3_3
               ->  Seq Scan on ways_008 ways_8  (cost=0.00..6567.26 rows=80726 width=2)
         ->  HashAggregate  (cost=2385.09..2385.10 rows=1 width=10)
               Group Key: ways_11.h3_3
               ->  Seq Scan on ways_32767 ways_11  (cost=0.00..2327.06 rows=11606 width=2)
         ->  HashAggregate  (cost=37.55..37.59 rows=4 width=10)
               Group Key: ways_10.h3_3
               ->  Seq Scan on ways_010 ways_10  (cost=0.00..36.70 rows=170 width=2)
(39 rows)

osmworld=# select h3_3, count(*) from ways group by 1 order by 2 desc limit 20;
 h3_3  | count  
-------+--------
 25764 | 890643
 26010 | 329973
 25994 | 203645
 25730 | 188810
 25995 | 139373
 26011 | 136930
 25780 | 118165
 25765 | 105996
 26009 | 100196
 25762 |  91177
 26014 |  75555
 26003 |  71479
 26008 |  70353
 25883 |  60808
 25634 |  59705
 25777 |  58151
 16749 |  57887
 25782 |  57509
 25638 |  57296
 25880 |  56838
(20 rows)
```

## Choose a PostgreSQL table access method

Use `-pg_table_am <name>` on the initial load. Both the generated SQL scripts and the JDBC loader apply
`USING` to every physical partition of `nodes`, `ways` and `multipolygon`, including the default partitions
`ways_32767` and `multipolygon_32767`. Relations, staging tables and metadata use the database default.

For pg_vexec, use a PostgreSQL server with PostGIS, hstore, h3 and the `vexec_parquet` extension installed.
Include `vexec,vexec_parquet` in `shared_preload_libraries` when starting that server.
The loader can then create the extension in the target database and write the rows into managed Parquet tables.
[pg_vexec Parquet setup](https://github.com/igor-suhorukov/pg_vexec/blob/main/modules/vexec_parquet/README.md)

```bash
java -jar loader/target/osm-to-pgsnapshot-schema-ng-1.0-SNAPSHOT.jar \
  -source_pbf cyprus-latest.osm.pbf \
  -pg_jdbc_url 'jdbc:postgresql://localhost:5432/osmworld?user=postgres' \
  -pg_table_am vexec_parquet -pg_table_am_extension vexec_parquet
```

Omit `-pg_jdbc_url` to generate the TSV files and SQL scripts for the same storage layout. Omit
`-pg_table_am_extension` when the access method is already registered in the target database.
Pass the exact catalog names for the method and its provider. Each can have a different name.
To list registered table access methods, run `SELECT amname FROM pg_am WHERE amtype = 't' ORDER BY amname`.

The method must support the OSM column types (including PostGIS geometry, hstore and arrays), bulk writes,
and the unique B-tree and GiST indexes created during finalization. The loader omits `COPY FREEZE` for
explicit methods other than `heap`. For incremental updates, choose a method supporting row changes and use
`-updatable` at initial load. Subsequent `-update` runs use the existing partitions.

## Load directly into PostgreSQL over JDBC:
With `-pg_jdbc_url` the loader streams rows into PostgreSQL with `COPY ... FROM STDIN` and writes no TSV files, import
scripts or multipolygon dumps: osmium sends the enriched blocks and the multipolygons through pipes, and gets its export
settings from standard input. The database must exist, and the user must be able to create the `postgis`, `hstore` and
`h3` extensions. The project image includes all three. The loader runs the same SQL resources as the PostGIS
image except the part of `database_init.sql` before `\c osmworld` (`ALTER SYSTEM` settings and `CREATE DATABASE`): tune
the server with `-c` options instead. `-pg_script_count` sets the number of COPY connections for nodes and ways
partitions, relations and ways crossing H3 cells get one more connection each, multipolygons one more. `-arrow_format`
and `-collect_only_statistics` can't be combined with `-pg_jdbc_url`.

Partitions must exist before the first row, so their boundaries come from the node density of a sample of PBF blocks
(up to 2048 blocks for known sizes, about one per MiB for streams of unknown size) and the same
`-data_partition_ratio` rule. They can differ from the file mode by an H3 cell of
resolution 2. Each partition is created and loaded in one transaction of its connection, so `COPY ... FREEZE` and the
WAL skip with `wal_level=minimal` work as in the file mode. The schema is committed before the data: a failed run rolls
back the loaded partitions and relations but leaves the empty schema, so recreate the database before the next run.

On Linux, run both images in the directory containing `cyprus-latest.osm.pbf`. Start a fresh database
without the `/input` mount and wait for PostgreSQL to accept TCP connections.

```bash
docker run --name postgis19-cyprus --shm-size=1g -e POSTGRES_PASSWORD=osmworld -d -p 5432:5432 \
  ghcr.io/igor-suhorukov/openstreetmap_h3:v1.3.0-postgis \
  -c shared_buffers='4096 MB' -c max_wal_size='32768 MB' -c min_wal_size='16384 MB'
docker logs -f postgis19-cyprus
```

After the log shows `PostgreSQL init process complete` and the server is ready, run these commands in another terminal.

```bash
docker exec postgis19-cyprus createdb -U postgres osmworld
docker run --rm --network host -e PGPASSWORD=osmworld -v "$PWD:/work" -w /work \
  ghcr.io/igor-suhorukov/openstreetmap_h3:v1.3.0 \
  -source_pbf /work/cyprus-latest.osm.pbf \
  -pg_jdbc_url 'jdbc:postgresql://localhost:5432/osmworld?user=postgres' \
  -worker_threads 16 -pg_script_count 8
```

Thailand (16 worker threads, 8 COPY connections) loads in about 19 s instead of
29 s for the loader and the import of the file mode, without 3.9 GB of TSV files and with the same table content.

## Update the database from a newer PBF:
A database loaded with `-updatable` (file mode or `-pg_jdbc_url`) can be brought up to date from a newer full PBF of
the same region with `-update`. Only new, changed and deleted objects are written; the tables, indexes and derived data
of the database stay, and readers see the old content until the update commits in one transaction.
``` bash
PGPASSWORD=osmworld java -jar loader/target/osm-to-pgsnapshot-schema-ng-1.0-SNAPSHOT.jar -source_pbf thailand-260904.osm.pbf -pg_jdbc_url "jdbc:postgresql://localhost:5432/osmworld?user=postgres" -worker_threads 16 -pg_script_count 8 -updatable
PGPASSWORD=osmworld java -jar loader/target/osm-to-pgsnapshot-schema-ng-1.0-SNAPSHOT.jar -source_pbf thailand-260911.osm.pbf -pg_jdbc_url "jdbc:postgresql://localhost:5432/osmworld?user=postgres" -worker_threads 16 -update
```
`-updatable` adds to the schema:
- `nodes.version`, `ways.version`, `ways.geom_hash` and `relations.version`. `geom_hash` is the 64-bit
  `farmhash::Fingerprint64` (Guava `Hashing.farmHashFingerprint64()`) of the way node coordinates as PBF integers in
  1e-7 degree units: int32 latitude, int32 longitude, little-endian, in way order. It finds ways whose nodes moved
  without a new way version;
- `INCLUDE (version)` in the unique index `idx_nodes_id (id, h3_3)`, `INCLUDE (version, geom_hash)` in
  `idx_ways_id (id, h3_3)`, and the primary key `pk_relations (id) INCLUDE (version)`;
- empty `nodes` and `ways` partitions for every H3 range, so new objects anywhere in the region find their partition;
- `osm_import_state`: one row per load or update with the source PBF name, the `osmosis_replication_*` fields of its
  header and the loader parameters that define the table content (`-scale_approx_calc`, `-skip_buildings`,
  `-skip_highway`, `-preserve_all_nodes`, the tag extensions with their multipolygon tag keys and rule fingerprints);
- `osm_change_log(import_id, object_type, id, operation)`: objects created (`C`), updated (`U`) and deleted (`D`) by
  each update, `object_type` is `N`, `W`, `R` or `M` (multipolygon). Use it to recompute tables derived from the
  changed objects, and delete old rows by `import_id`.

Without `-updatable` the schema, the TSV files and the database content stay as before.

How `-update` works:
1. It takes `pg_try_advisory_lock`, so a second update of the same database is refused at once. The update is refused
   when the database was loaded without `-updatable`, when the content parameters or the extension rules (for
   `poi-organicmaps` the SHA-256 of its rule files) differ from the stored ones, and when the PBF is older than the
   database by its replication sequence (or timestamp). The same PBF exits immediately without changes.
   Foreign keys of other tables that reference `nodes`, `ways`, `relations`, `relation_members` or `multipolygon`
   refuse the update before any work, with their list: the update deletes and inserts the changed rows, so a
   referenced object that is deleted or moves to another H3 cell would fail its commit. Drop them before `-update`
   and add them again after it.
2. The ids, versions and line hashes of the database are read by binary `COPY` over the id indexes into sorted arrays
   (about 110 MB of heap for this PBF).
3. The usual pass over `osmium add-locations-to-ways` skips unchanged objects before any geometry work and streams
   the rows of changed and new objects into unlogged `osm_delta_*` tables; objects of the database not seen in the PBF
   are deleted.
4. Multipolygons are recomputed only for affected area relations (changed relations, relations with changed, new or
   deleted member ways, and area relations whose member ways are not in `ways`, e.g. skipped by `-skip_buildings`):
   `osmium getid -r` extracts them with their members into a temporary file and `osmium export` builds the polygons.
   This runs concurrently with the row changes.
5. One transaction deletes and inserts the changed rows of `nodes`, `ways`, `relations`, `relation_members` and
   `multipolygon` and writes `osm_import_state` and `osm_change_log`. A failure rolls everything back; the next run
   drops the leftover `osm_delta_*` tables.
6. `VACUUM` runs on the changed tables, with `ANALYZE` where at least 10% of the rows changed.

The update exits with code 3 when it is refused and with code 2 for invalid options: `-update` needs `-pg_jdbc_url`
and can't be combined with `-arrow_format` or `-collect_only_statistics`. The source must be a full
PBF with object versions (not OSC diffs); `osm_file_*` and `osm_stat_*` keep describing the initial load. Derived tables
such as the ones of `h3_indexes.sql` are not updated. After a large delta the tables keep the space of deleted rows
for later inserts, and an update of a large delta is not faster than a full load: the gain is that the database and
its derived data stay online.

16 worker threads, 8 COPY connections, PostgreSQL 19 in Docker; every update gave the same content as the
full load of the new PBF:

| | Time | Changed rows |
|-|-----:|-------------:|
| Full load with `-updatable` | 18–23 s | |
| Update for a week (Geofabrik 2026-09-04 → 2026-09-11) | 9 s | 12,500 |
| Update for 16 months (2025-05-24 → 2026-09-04) | 26–28 s | 1.16 million |
| The same PBF again | 0.4 s | 0 |

`-updatable` makes the initial load about 1–2 s longer and the database 8.5% larger (3,066 MB instead of 2,826 MB).

## Administrative units (`-admin_units`)

`-admin_units` builds a directory of administrative units from the PBF and binds buildings, POIs and some other objects
to their leaf units in the new column `admin_units`. It works with TSV files, `-arrow_format` and `-pg_jdbc_url`;
`-update` and `-updatable` are not supported yet. The design, the decisions and the measurements are in
`admin_units/PLAN.md`.

Before the PBF blocks are read, osmium extracts the boundaries into a temporary directory next to the PBF:
`tags-filter r/boundary=administrative`, `export` of their polygons and `cat` of the relations to OPL. The directory is
built in Java:
- a unit is a `boundary=administrative` relation with a numeric `admin_level`, its key is the relation id. Relations
  without an assembled polygon, for example foreign units cut by the extract, stay in the directory as parents;
- the parent is the deepest lower level unit that holds at least `-parent_share` (0.9) of the unit area. The `subarea`
  member of the parent relation is used where geometry is not enough: the parent holds at least `-subarea_share` (0.5)
  of the unit, or one of them has no polygon. A deeper candidate wins, on the same level the `subarea` link. A link
  with less than 0.5 of the area is ignored;
- for levels that cut across the hierarchy (municipalities, level 7 in Thailand) the parent level is the most common
  parent level of the confirmed `subarea` links of the country, and geometry picks the unit of that level;
- the own territory of a unit is the unit minus its descendants. It is cut into pieces of at most 256 vertices along
  lines of the 1e-7 degree OSM grid and kept in a compact in-memory index: integer coordinates and a packed Hilbert
  R-tree (37 MB for Thailand). A piece with 16 edges or more is split into up to 32 latitude bands that list the edges
  crossing each band, so a point is tested only against the edges of its band (8 MB more for Thailand). All overlays
  are snap-rounded to the OSM grid.

The leaf units of an object are the units whose own territory contains it. The column is filled only for buildings
(ways, multipolygons and nodes with `building`), POIs (`is.poi` of the `poi-organicmaps` extension), address points
(`addr:housenumber`), `public_transport=platform|stop_position`, `railway=platform|train_station_entrance`,
`highway=platform`, `amenity=parking|toilets|atm|fuel`, `boundary=national_park|protected_area`,
`leisure=nature_reserve` and `place=*`. Administrative boundaries themselves (`boundary=administrative|land_area`) and
rivers (`waterway=river|riverbank`, `natural=water` with `water=river`) always get `NULL`, as all other objects and the
objects outside all units.

| Column | PostgreSQL | Parquet, Arrow IPC | Content |
|---|---|---|---|
| `admin_units` | `bigint[]` | `list<int64>` | relation ids of the leaf units: the primary unit first, then by descending share |
| `admin_unit_shares` (with `-admin_unit_shares`) | `real[]` | `list<float32>` | share of the object in each unit, same order and length |

- A node gets every own territory that contains it, a node exactly on the common boundary of two units gets both:
  points are compared in integer 1e-7 degree coordinates. The primary unit is the one with the higher `admin_level`,
  then the smaller area, then the smaller id; the share of a node is 1.
- A closed way (4 points or more) and a multipolygon get area shares, an open line gets length shares. A unit is kept
  if the share is at least `-min_share` (0.01) or the piece is at least `-min_area_m2` (1 ha) or `-min_length_m`
  (100 m). Shares are not normalized: a sum below 1 means that a part of the object is outside all units. The primary
  unit is the one with the largest share, then the higher `admin_level`.
- Two units for one object come from overlapping branches (a municipality and a tambon), from a child that sticks out
  of its parent and from objects on or across boundaries.

The directory is written after all objects are bound:

| Output | Files |
|---|---|
| TSV files | `admin_units/unit.tsv`, `unit_region.tsv` and `state.tsv`; `sql_finalize/admin_units_import.sql` loads them into `admin.unit`, `admin.unit_region` and `admin.state` |
| `-arrow_format` | `arrow/admin_units/admin_units` and `arrow/admin_units/admin_regions` with the extension of the format; Parquet geometry follows `-geoparquet_version`, Arrow IPC marks `geom` as `geoarrow.wkb` |
| `-pg_jdbc_url` | `admin.unit`, `admin.unit_region` and `admin.state` are loaded by COPY in the same run, together with the other finalization scripts; no TSV files are written |
| `-admin_units_export <dir>` | `admin_units.jsonl` (one unit per line, no geometry), `admin_units.geojsonl` and `admin_regions.geojsonl` (GeoJSONSeq), `admin_units.parquet`, `admin_regions.parquet` and `admin_units_state.json` |

`admin_units` (table `admin.unit`) has `id`, `admin_level`, `parent_id`, `parent_source` (`G` geometry, `S` `subarea`),
`parent_share`, `path` (ids from the root to the unit), `depth`, `children`, `name` (in the order of `-name_lang`,
default `name,en`; then `name`, `int_name` and the first `name:*`), `names` (all `name`, `name:*`, `*_name` and
`*_name:*` tags), `tags`, `h3_3`, `geom` (the unit polygon), `area_m2` and `own_area_m2` (spherical areas).
`admin_regions` (table `admin.unit_region`) has the pieces of the own territories: `unit_id`, `part_no`, `admin_level`
and `geom`. A program without a database finds the leaf unit of a point by testing these pieces and needs no
hierarchy; only the loader index gives the exact boundary rule above, a test on `double` coordinates puts a point on a
boundary on one side.

`h3_3` of a unit is the sorted list of the `h3_3` cells (including 32767) of the objects bound to the unit or to its
descendants. A query for a subtree reads only these partitions:
```sql
SELECT count(*) FROM ways w, admin.unit u
WHERE u.id = 1908828 AND w.h3_3 = ANY (u.h3_3)
  AND w.admin_units && ARRAY(SELECT id FROM admin.unit WHERE path @> ARRAY[1908828::bigint]);
```
```sql
WITH u AS (SELECT list(id) ids FROM 'arrow/admin_units/admin_units.parquet' WHERE list_contains(path, 1908828)),
     c AS (SELECT unnest(h3_3) h33 FROM 'arrow/admin_units/admin_units.parquet' WHERE id = 1908828)
SELECT w.id FROM 'arrow/ways/*.parquet' w, u
WHERE w.h33 IN (SELECT h33 FROM c) AND list_has_any(w.admin_units, u.ids);
```

Every Parquet and Arrow IPC file, with or without `-admin_units`, has the key `openstreetmap_h3:import_state` in its
metadata (Parquet key-value metadata, Arrow IPC footer): the operation, the PBF name, the replication timestamp,
sequence and URL of the PBF header and the load parameters, as in `osm_import_state`. With `-admin_units` the files
with the column and the directory files also have the key `openstreetmap_h3:admin_units`: key and rules versions, the
directory fingerprint, the column names and the directory and binding parameters; the directory files and
`admin.state.parameters` add a report (units, regions, bound objects, objects with several units and outside all
units by kind). The run time is not written, so two runs on the same PBF give byte-identical files. Equal fingerprints
of a data file and a directory file mean the same directory:
```sql
SELECT count(*) files, count(DISTINCT decode(value)::JSON->>'fingerprint') fingerprints
FROM parquet_kv_metadata('arrow/*/*.parquet') WHERE decode(key) = 'openstreetmap_h3:admin_units';
```

The fingerprint is the SHA-256 of the extracted relations and polygons, `-name_lang`, `-parent_share`,
`-subarea_share` and the format and rules versions. `-admin_units_cache <dir>` keeps the built directory in
`admin_index.bin` and reuses it while the fingerprint stays the same; osmium still extracts the boundaries.
`-admin_units_only` with `-admin_units_export` only builds and exports the directory; it can't be combined with
`-pg_jdbc_url`.

Thailand (2025-05 PBF, 2,381 units, 16 worker threads, TSV and Parquet): the boundary extraction takes 3.0 s, the
directory 9.5 s or 0.1 s from the cache (36 MB), the binding adds about 0.8 s to the block processing and the directory
files 0.8 s. The load takes 21.4 s with the cache and 31.1 s the first time instead of 16.9 s without `-admin_units`;
with `-admin_unit_shares` and `-admin_units_export` 22.5 s with the cache. 207,903 nodes (18,638 with two units or more), 1,181,425 ways (153,965) and
2,738 multipolygons (388) get `admin_units`; 148,159 of 1,133,408 bound buildings (13%) have two units or more, mostly
where a municipality overlaps a tambon. The other columns and files are the same as without `-admin_units`. With
`-pg_jdbc_url` (8 connections) and the cache the load takes 24.9 s instead of 20.2 s, mostly the boundary extraction,
and the database has the same content as the imported TSV files. A point lookup over the Thailand nodes takes
0.31 µs, 0.62 µs without the latitude bands.

## Apache Parquet export

Parquet export activated with "-arrow_format PARQUET" command line parameter.

Parquet files follow the PostgreSQL partitions by `h3_3`:

| File | Rows |
|---|---|
| `arrow/nodes/nodes_NNN.parquet` | nodes of partition NNN |
| `arrow/ways/ways_NNN.parquet` | ways of partition NNN |
| `arrow/ways/ways_32767.parquet` | ways whose nodes are in different H3 cells |
| `arrow/multipolygon/multipolygon_NNN.parquet` | multipolygons of partition NNN |
| `arrow/multipolygon/multipolygon_32767.parquet` | multipolygons that intersect several H3 cells |
| `arrow/relations/relations.parquet` | all relations |

Rows of a file are sorted by (`h33`, `id`), so the min/max statistics of files and row groups let readers skip data by
`h33` and `id`. Partition ranges are estimated from a sample of the PBF before the run, as with `-pg_jdbc_url`; they can
differ from the ranges of TSV import scripts written in the same run. The `h33` of a multipolygon is the H3 cell it
intersects, or 32767 when it intersects several cells: the same value as `h3_3` of the `multipolygon` table.

While PBF blocks are processed, rows are collected per H3 cell in Arrow IPC files in `arrow/spill`; then DuckDB writes
each partition file and the intermediate files are deleted. Multipolygon rows of `osmium export` are processed in
`-worker_threads` threads (tags of the extensions, `h33`, WKB) and collected in the same way; the multipolygon TSV is
written only for the PostgreSQL import. `-spill_compression` chooses their compression: `ZSTD`
(default, level `-spill_zstd_level`, 1 by default) or `NONE`. Thailand takes 1.35 GB of intermediate files with ZSTD
level 1 and 2.4 GB without compression, for 1.1 GB of Parquet files. The export needs a PBF sorted by type and id
(`osmium sort`), otherwise it stops with an error.

`-parquet_compression` chooses the codec of all Parquet files: `ZSTD` (default), `LZ4` or `SNAPPY`. DuckDB writes `LZ4`
as the Parquet `LZ4_RAW` codec, which needs Spark 3.4+, parquet-java 1.13+, Arrow/pyarrow or DuckDB to read. On Thailand
the Parquet files take 1.15 GB with ZSTD, 1.53 GB with LZ4 and SNAPPY; LZ4 and SNAPPY write them about 0.5 s faster.

`-arrow_format ARROW_IPC` writes the same partition files in the Arrow IPC file format (`.arrow`, also readable as
Feather V2): `nodes_NNN.arrow`, `ways_NNN.arrow`, `ways_32767.arrow`, `relations.arrow`, `multipolygon_NNN.arrow` and
`multipolygon_32767.arrow`, rows sorted by (`h33`, `id`). Record batches of nodes, ways and relations have up to 65,536
rows and never span two H3 cells, so a reader can take the batches of one cell. Multipolygon files are written by DuckDB
with the `nanoarrow` community extension, installed into `~/.duckdb/extensions` on first use (this needs internet
access once); their batches of up to 65,536 rows may span cells. `-arrow_ipc_compression ZSTD` compresses record
batches: Thailand takes 1.27 GB instead of 2.42 GB, and readers need ZSTD support of Arrow IPC. Without compression
(the default) any Arrow IPC reader opens the files.

Arrow IPC has no statistics of its own, so every `.arrow` file keeps a batch index in the custom metadata of its footer,
key `openstreetmap_h3:batch_statistics`: for each record batch, in the footer order, the row count and the minimum and
maximum of `id`, `h33` and `h38` (only the columns the file has).
```json
{"version":1,"batches":[{"rows":5,"id":[101,106],"h33":[24898,24898],"h38":[1631758505,1631758811]}]}
```
A reader picks the batches it needs and loads only them, e.g. with pyarrow:
```python
reader = pyarrow.ipc.open_file("arrow/ways/ways_004.arrow")
batches = json.loads(reader.metadata[b"openstreetmap_h3:batch_statistics"])["batches"]
cell = [reader.get_batch(i) for i, b in enumerate(batches) if b["h33"][0] <= 25764 <= b["h33"][1]]
```
Arrow Java returns the same map from `ArrowFileReader.getMetaData()` after the footer is read. Query engines (DuckDB,
Polars, DataFusion) don't use this index.

The `lineStringWkb` column of ways and the `wkb` column of multipolygons are ISO WKB (little-endian, 2D, longitude and
latitude, OGC:CRS84 = EPSG:4326, no SRID); a way of one node is a Point, a multipolygon is a MultiPolygon.
`-geoparquet_version` chooses how these columns are written:

| Value | Parquet column | `geo` metadata | Readers |
|---|---|---|---|
| `V1` (default) | BYTE_ARRAY | GeoParquet 1.0.0 | any Parquet reader, GeoParquet 1.x readers see a geometry column |
| `BOTH` | GEOMETRY logical type, bounding box per row group | GeoParquet 1.0.0 | Parquet readers with the GEOMETRY type (Arrow/pyarrow 20+) |
| `V2` | GEOMETRY logical type, bounding box per row group | GeoParquet 2.0.0 | Parquet readers with the GEOMETRY type (Arrow/pyarrow 20+) |
| `BLOB` | BYTE_ARRAY | none | any Parquet reader, the column is plain binary |

The file `geo` metadata has the bounding box of the file and the geometry types; CRS is not written, which means
OGC:CRS84. `bboxWkb` of ways stays a plain WKB binary column. In Arrow IPC files `lineStringWkb` and the multipolygon
`wkb` are the same WKB marked as the GeoArrow `geoarrow.wkb` extension type with CRS `OGC:CRS84` (as an authority code
in `lineStringWkb`, as PROJJSON in multipolygon files written by DuckDB): DuckDB reads them as `GEOMETRY('OGC:CRS84')`,
and pyarrow with geoarrow-pyarrow or `geopandas.GeoDataFrame.from_arrow` as geometry columns; readers without GeoArrow
see plain binary WKB.

Multipolygon `tags` is a map like `tags` of nodes, ways and relations: the relation tags from `osmium export` plus the
tags of the extensions (`is.poi`), keys sorted, pairs with an empty key or value dropped, the first value kept when a
key repeats. Multipolygon files written by DuckDB use its map layout (`entries` with nullable values) in Arrow IPC.
OpenStreetMap H3 also allows you to convert data to Apache Parquet and process it in Hadoop and Apache Spark/Sedona. In this project, it allows you to do the same as osm-parquetizer but with additional data and collected geo coordinates for ways, as well as enriched h3 geo indexes. The files are successfully uploaded to the DuckDB Geo extension, I checked this and I will tell you the details in the publication.

```
./spark-shell --packages org.apache.sedona:sedona-python-adapter-3.0_2.12:1.3.1-incubating,org.apache.sedona:sedona-viz-3.0_2.12:1.3.1-incubating,org.datasyslab:geotools-wrapper:1.3.0-27.2 --conf spark.sql.extensions=org.apache.sedona.sql.SedonaSqlExtensions

23/03/26 21:36:19 WARN Utils: Your hostname, geohost resolves to a loopback address: 127.0.1.1; using 192.168.0.209 instead (on interface wlp0s20f3)
23/03/26 21:36:19 WARN Utils: Set SPARK_LOCAL_IP if you need to bind to another address
WARNING: An illegal reflective access operation has occurred
WARNING: Illegal reflective access by org.apache.spark.unsafe.Platform (file:/home/geo/dev/tools/spark-3.2.2-bin-hadoop3.2/jars/spark-unsafe_2.12-3.2.2.jar) to constructor java.nio.DirectByteBuffer(long,int)
WARNING: Please consider reporting this to the maintainers of org.apache.spark.unsafe.Platform
WARNING: Use --illegal-access=warn to enable warnings of further illegal reflective access operations
WARNING: All illegal access operations will be denied in a future release
:: loading settings :: url = jar:file:/home/geo/dev/tools/spark-3.2.2-bin-hadoop3.2/jars/ivy-2.5.0.jar!/org/apache/ivy/core/settings/ivysettings.xml
Ivy Default Cache set to: /home/geo/.ivy2/cache
The jars for the packages stored in: /home/geo/.ivy2/jars
org.apache.sedona#sedona-python-adapter-3.0_2.12 added as a dependency
org.apache.sedona#sedona-viz-3.0_2.12 added as a dependency
org.datasyslab#geotools-wrapper added as a dependency
:: resolving dependencies :: org.apache.spark#spark-submit-parent-47c49091-20ed-49ad-88f1-026d43baeed8;1.0
	confs: [default]
	found org.apache.sedona#sedona-python-adapter-3.0_2.12;1.3.1-incubating in central
	found org.locationtech.jts#jts-core;1.18.2 in local-m2-cache
	found org.wololo#jts2geojson;0.16.1 in central
	found org.apache.sedona#sedona-core-3.0_2.12;1.3.1-incubating in central
	found org.apache.sedona#sedona-common;1.3.1-incubating in central
	found org.apache.sedona#sedona-sql-3.0_2.12;1.3.1-incubating in central
	found org.scala-lang.modules#scala-collection-compat_2.12;2.5.0 in central
	found org.apache.sedona#sedona-viz-3.0_2.12;1.3.1-incubating in central
	found org.beryx#awt-color-factory;1.0.0 in central
	found org.datasyslab#geotools-wrapper;1.3.0-27.2 in central
:: resolution report :: resolve 275ms :: artifacts dl 11ms
	:: modules in use:
	org.apache.sedona#sedona-common;1.3.1-incubating from central in [default]
	org.apache.sedona#sedona-core-3.0_2.12;1.3.1-incubating from central in [default]
	org.apache.sedona#sedona-python-adapter-3.0_2.12;1.3.1-incubating from central in [default]
	org.apache.sedona#sedona-sql-3.0_2.12;1.3.1-incubating from central in [default]
	org.apache.sedona#sedona-viz-3.0_2.12;1.3.1-incubating from central in [default]
	org.beryx#awt-color-factory;1.0.0 from central in [default]
	org.datasyslab#geotools-wrapper;1.3.0-27.2 from central in [default]
	org.locationtech.jts#jts-core;1.18.2 from local-m2-cache in [default]
	org.scala-lang.modules#scala-collection-compat_2.12;2.5.0 from central in [default]
	org.wololo#jts2geojson;0.16.1 from central in [default]
	---------------------------------------------------------------------
	|                  |            modules            ||   artifacts   |
	|       conf       | number| search|dwnlded|evicted|| number|dwnlded|
	---------------------------------------------------------------------
	|      default     |   10  |   0   |   0   |   0   ||   10  |   0   |
	---------------------------------------------------------------------
:: retrieving :: org.apache.spark#spark-submit-parent-47c49091-20ed-49ad-88f1-026d43baeed8
	confs: [default]
	0 artifacts copied, 10 already retrieved (0kB/7ms)
23/03/26 21:36:19 WARN NativeCodeLoader: Unable to load native-hadoop library for your platform... using builtin-java classes where applicable
Using Spark's default log4j profile: org/apache/spark/log4j-defaults.properties
Setting default log level to "WARN".
To adjust logging level use sc.setLogLevel(newLevel). For SparkR, use setLogLevel(newLevel).
Spark context Web UI available at http://192.168.0.209:4040
Spark context available as 'sc' (master = local[*], app id = local-1679855783524).
Spark session available as 'spark'.
Welcome to
      ____              __
     / __/__  ___ _____/ /__
    _\ \/ _ \/ _ `/ __/  '_/
   /___/ .__/\_,_/_/ /_/\_\   version 3.2.2
      /_/
         
Using Scala version 2.12.15 (OpenJDK 64-Bit Server VM, Java 11.0.18)
Type in expressions to have them evaluated.
Type :help for more information.

scala> 

scala> val ways = spark.read.parquet("/home/geo/dev/map/phuket3/phuket_loc_ways/arrow/ways/*.parquet")
ways: org.apache.spark.sql.DataFrame = [id: bigint, h33: smallint ... 17 more fields]

scala> ways.createOrReplaceTempView("ways")

scala> spark.time(sql("select id,h33,tags,ST_SetSRID(ST_GeomFromWKB(lineStringWkb),4326) wkb_str from ways where closed and (tags['building']='school' or (tags['building'] is not null and tags['amenity']='school')) limit 50")).show()
Time taken: 126 ms
+---------+-----+--------------------+--------------------+                     
|       id|  h33|                tags|             wkb_str|
+---------+-----+--------------------+--------------------+
| 31985155|25764|{building -> scho...|LINESTRING (100.5...|
| 31985189|25764|{building -> scho...|LINESTRING (100.5...|
| 31985207|25764|{building -> scho...|LINESTRING (100.5...|
| 31988377|25764|{building -> scho...|LINESTRING (100.5...|
| 31988502|25764|{amenity -> libra...|LINESTRING (100.5...|
| 31988658|25764|{building -> scho...|LINESTRING (100.5...|
| 31988661|25764|{building -> scho...|LINESTRING (100.5...|
| 31988692|25764|{building -> scho...|LINESTRING (100.5...|
| 31988865|25764|{building -> scho...|LINESTRING (100.5...|
| 31989612|25764|{building -> scho...|LINESTRING (100.5...|
|101939892|25880|{building -> school}|LINESTRING (100.5...|
|492451660|25880|{building -> school}|LINESTRING (100.5...|
|492451661|25880|{building -> school}|LINESTRING (100.5...|
|492451663|25880|{building -> school}|LINESTRING (100.5...|
|492451668|25880|{building -> school}|LINESTRING (100.5...|
|492451672|25880|{building -> school}|LINESTRING (100.5...|
|492483595|25880|{building -> school}|LINESTRING (100.5...|
|272560749|25764|{building -> scho...|LINESTRING (100.5...|
|272560751|25764|{building -> scho...|LINESTRING (100.5...|
|272560753|25764|{building -> scho...|LINESTRING (100.5...|
+---------+-----+--------------------+--------------------+
only showing top 20 rows
```

Node:
```
scala> spark.read.parquet("/home/geo/arrow/nodes/*.parquet").printSchema
root                                                                            
|-- id: long (nullable = true)
|-- h33: short (nullable = true)
|-- h38: integer (nullable = true)
|-- latitude: double (nullable = true)
|-- longitude: double (nullable = true)
|-- tags: map (nullable = true)
|    |-- key: string
|    |-- value: string (valueContainsNull = true)
```
Way:
```
scala> spark.read.parquet("/home/geo/arrow/ways/*.parquet").printSchema
root                                                                            
|-- id: long (nullable = true)
|-- h33: short (nullable = true)
|-- h38: integer (nullable = true)
|-- latitude: double (nullable = true)
|-- longitude: double (nullable = true)
|-- tags: map (nullable = true)
|    |-- key: string
|    |-- value: string (valueContainsNull = true)
|-- pointIdxs: array (nullable = true)
|    |-- element: long (containsNull = true)
|-- h33Center: short (nullable = true)
|-- closed: boolean (nullable = true)
|-- building: boolean (nullable = true)
|-- highway: boolean (nullable = true)
|-- scale: float (nullable = true)
|-- lineStringWkb: binary (nullable = true)
|-- bboxWkb: binary (nullable = true)
|-- h38Indexes: array (nullable = true)
|    |-- element: integer (containsNull = true)
|-- bboxMinX: double (nullable = true)
|-- bboxMaxX: double (nullable = true)
|-- bboxMinY: double (nullable = true)
|-- bboxMaxY: double (nullable = true)
```
Relation:
```
scala> spark.read.parquet("/home/geo/arrow/relations/*.parquet").printSchema
root
|-- id: long (nullable = true)
|-- tags: map (nullable = true)
|    |-- key: string
|    |-- value: string (valueContainsNull = true)
|-- memberId: array (nullable = true)
|    |-- element: long (containsNull = true)
|-- memberType: array (nullable = true)
|    |-- element: byte (containsNull = true)
|-- memberRole: array (nullable = true)
|    |-- element: string (containsNull = true)
```
Multipolygon:
```
scala> spark.read.parquet("/home/geo/arrow/multipolygon/*.parquet").printSchema
root
|-- id: long (nullable = true)
|-- h33: short (nullable = true)
|-- wkb: binary (nullable = true)
|-- tags: map (nullable = true)
|    |-- key: string
|    |-- value: string (valueContainsNull = true)
```

### Use case diagram
![Usecase](http://www.plantuml.com/plantuml/proxy?cache=no&src=https://raw.githubusercontent.com/igor-suhorukov/openstreetmap_h3/master/Usecase.puml)

### Project flowchart diagram

![OsmPbfTransformation](http://www.plantuml.com/plantuml/proxy?cache=no&src=https://raw.githubusercontent.com/igor-suhorukov/openstreetmap_h3/master/OsmPbfTransformation.uml)

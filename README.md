# Airbnb NoSQL Data Modeling and Aggregation (MongoDB Atlas)

Schema redesign and analytics on the MongoDB Atlas `sample_airbnb` dataset, using only the MongoDB Aggregation Framework in `mongosh`. The project moves embedded reviews into a referenced collection to remove unbounded array growth, and builds aggregation pipelines for cleanliness analysis and weighted listing ranking.

**Tooling:** MongoDB Atlas, `mongosh`, MongoDB Aggregation Framework, BSON schema design

> Origin: coursework for CSCU9B4 (NoSQL Databases), completed as a group. See [Notes on Provenance](#notes-on-provenance).

---

## 1. Project Overview

**Problem.** In `sample_airbnb.listingsAndReviews`, every listing document embeds all of its reviews in a `reviews` array. That is an unbounded array: it grows with every new review, and MongoDB caps a single BSON document at 16 MB.

**Dataset scale** (`sample_airbnb` -> `listingsAndReviews`):

| Metric | Value |
|---|---|
| Listing documents | 5,555 |
| Extracted / nested review records | 149,792 |
| Uncompressed data size | 94.36 MB |
| Storage size | 58.21 MB |
| Average document size | 16.99 KB |

**Objectives**

1. Explore customer review data with aggregation pipelines (cleanliness by property type).
2. Rank listings with a custom multi-criteria weighted score.
3. Normalize the schema to a One-to-Many reference model using only aggregation stages (no re-upload, no dropping the database), and prove the link is intact by reconstructing a listing with `$lookup`.

---

## 2. Data Architecture and Schema Design

### Original embedded model

Each listing document contains a `reviews` array of review sub-documents. Each review carries `_id`, `date`, `reviewer_id`, `reviewer_name`, and `comments`.

### Why unbounded embedded arrays are a risk

- **16 MB BSON limit.** A listing that keeps accumulating long text reviews could eventually exceed 16 MB; MongoDB would then reject further writes to that document, so no new reviews could be added for that listing.
- **Read/write amplification.** Reading a listing to get one field (name, price) loads the whole document, including the reviews array. Adding a review with `$push` rewrites the whole document.
- **Working-set bloat.** Large listing documents consume WiredTiger cache that other data could use.
- **Indexing and access.** Fetching, for example, the most recent 10 reviews from a large embedded array means processing the array rather than using an index scan on a separate collection.

These last three points are the report's design reasoning; the project did not measure them (see [Section 5](#5-engineering-trade-offs-and-limitations)).

Context from the verified figures: the current average document size is 16.99 KB, far below 16 MB. The 16 MB risk is about future growth of popular listings, not a limit the sample data is hitting today.

### Normalized One-to-Many reference model

| Collection | Contents |
|---|---|
| `listingsAndReviews` | One document per listing, with the `reviews` array removed |
| `reviews` | One document per review (`_id`, `date`, `reviewer_id`, `reviewer_name`, `comments`) plus a `listing_id` field referencing the parent listing's `_id` |

Benefits claimed in the report:

- Listing documents stay small.
- Reviews can be indexed independently (the report suggests `listing_id`, `date`, `reviewer_name` as candidates; no indexes were created in the report).
- Reviews can be paginated without loading the full set.
- New reviews are standalone inserts that do not rewrite the listing document.
- `$lookup` can rebuild the original embedded shape on demand.

**Naming note:** the report calls the review collection `reviews`. This README uses `reviews` in all code. If you want `reviews_collection`, change the `$out` target in Pipeline 1 and the `from` field in Pipeline 3.

---

## 3. Aggregation Pipelines and Analytics

The code below is the exact code from the project repository. The report describes each pipeline by stage and rationale; the repository supplies the full queries.

### 3.1 Cleanliness by property type (Question 1)

Goal: average cleanliness score per property type, keeping only types with an average strictly above 9.5, highest first.

Fields: `review_scores.review_scores_cleanliness` (0 to 10 scale) and `property_type`.

Stages: `$match` (non-null score) -> `$group` (`$avg`) -> `$match` (> 9.5) -> `$sort` (descending) -> `$project` (rename `_id`, round to 2 decimals).

```javascript
db.listingsAndReviews.aggregate([
  { $match: { "review_scores.review_scores_cleanliness": { $exists: true, $ne: null } } },
  { $group: {
      _id: "$property_type",
      avgCleanliness: { $avg: "$review_scores.review_scores_cleanliness" }
  } },
  { $match: { avgCleanliness: { $gt: 9.5 } } },
  { $sort: { avgCleanliness: -1 } },
  { $project: {
      _id: 0,
      propertyType: "$_id",
      avgCleanliness: { $round: ["$avgCleanliness", 2] }
  } }
])
```

Design note from the report: `$avg` already ignores missing/null values, but filtering first with `$match` makes the intent explicit and the output easier to interpret.

**Reported result:** 9 property types have an average above 9.5.

- Six types average a perfect 10: houseboats, earth houses, huts, treehouses, campers/RVs, trains.
- Three more: Farm Stay (9.71), Guest Suite (9.65), Cottage (9.59).
- The report attributes the perfect scores to small sample sizes for those types. This is an interpretation; per-type listing counts were not shown.

### 3.2 Weighted multi-criteria score (Question 2)

Goal: find the top 5 listings worldwide using a personalized score built from three review sub-scores.

Filters in the first `$match`:

- `bedrooms >= 1`
- `price > 0`
- location, cleanliness, and value review scores all non-null

Score formula (weights sum to 1.0, so the maximum is 10):

```
myScore = (review_scores_location * 0.40)
        + (review_scores_cleanliness * 0.35)
        + (review_scores_value * 0.25)
```

Weight rationale (from the report): location is highest because area quality and convenience matter most for a trip; cleanliness is next as a near non-negotiable; value is lowest because the group preferred paying slightly more over compromising on the other two.

Stages: `$match` -> `$addFields` (computed `myScore`, rounded to 2 decimals) -> `$sort` (descending) -> `$limit` (5) -> `$project`.

```javascript
db.listingsAndReviews.aggregate([
  // Listings with core review metrics plus practical stay criteria
  { $match: {
      "review_scores.review_scores_cleanliness": { $exists: true, $ne: null },
      "review_scores.review_scores_location": { $exists: true, $ne: null },
      "review_scores.review_scores_value": { $exists: true, $ne: null },
      "bedrooms": { $gte: 1 },
      "price": { $gt: 0 }
  }},
  // Custom weighted score from 3 review dimensions
  { $addFields: {
      myScore: {
        $round: [
          { $add: [
            { $multiply: ["$review_scores.review_scores_location", 0.4] },
            { $multiply: ["$review_scores.review_scores_cleanliness", 0.35] },
            { $multiply: ["$review_scores.review_scores_value", 0.25] }
          ]},
          2
        ]
      }
  }},
  { $sort: { myScore: -1 } },
  { $limit: 5 },
  { $project: {
      _id: 0,
      name: 1,
      propertyType: "$property_type",
      location: "$address.market",
      country: "$address.country",
      bedrooms: 1,
      price: 1,
      cleanlinessScore: "$review_scores.review_scores_cleanliness",
      locationScore: "$review_scores.review_scores_location",
      valueScore: "$review_scores.review_scores_value",
      myScore: 1
  }}
])
```

`$addFields` computes the score at query time and does not modify the collection. No country filter is applied.

**Reported result:** all five top listings scored a perfect 10, from five countries: Portugal, Brazil, Australia, the United States, and Turkey. Nightly prices varied widely, for example "Be Happy in Porto" at $30.00 versus "Charming Flat in Downtown Moda" (Istanbul) at $527.00. The report's group picks were "Be Happy in Porto" and "Copacabana Apartment in Posto 6" (Rio de Janeiro).

### 3.3 Schema normalization pipelines (Question 3, Part C)

All restructuring is done with aggregation stages only.

**Pipeline 1: extract reviews into a new collection**

```javascript
db.listingsAndReviews.aggregate([
  { $unwind: "$reviews" },
  { $addFields: { "reviews.listing_id": "$_id" } },
  { $replaceRoot: { newRoot: "$reviews" } },
  { $out: "reviews" }
])
```

- `$unwind` emits one document per review while keeping access to the parent's fields.
- `$addFields` injects the `listing_id` foreign key into the review before it is promoted.
- `$replaceRoot` promotes the review to the top level and preserves all original review fields without listing them (chosen over `$project` for that reason).
- `$out` writes the new collection, creating it if it does not exist.

**Pipeline 2: remove embedded reviews from listings**

```javascript
// $unset removes the embedded field and $merge writes the updated version back
db.listingsAndReviews.aggregate([
  { $unset: "reviews" },
  { $merge: { into: "listingsAndReviews", whenMatched: "replace" } }
])
```

- `$unset` removes the `reviews` field from each document.
- `$merge` with `whenMatched: "replace"` writes each document back in place. The report chose `$merge` over `$out` because `$out` replaces the whole collection and would lose its indexes.

**Pipeline 3: reconstruct a listing to verify the link**

```javascript
db.listingsAndReviews.aggregate([
  { $limit: 1 },
  { $lookup: {
      from: "reviews",
      localField: "_id",
      foreignField: "listing_id",
      as: "reviews"
  }}
])
```

`$lookup` is a left outer join matching the listing `_id` to `reviews.listing_id` and returns the reviews as a `reviews` array, reproducing the original embedded structure. In the report's check, the listing "Ribeira Charming Duplex", which originally had 51 reviews, came back with all 51, each with its original fields plus `listing_id`.

---

## 4. How to Run and Reproduce

The report states that the pipelines were run against `listingsAndReviews` in Atlas using `mongosh`; it does not give setup commands. Steps 1 to 3 are standard Atlas setup and are not taken from the report.

1. **Create a cluster.** In MongoDB Atlas, create a cluster (a free-tier cluster is sufficient for a dataset of this size).
2. **Load the sample data.** In Atlas, use "Load Sample Dataset". This creates `sample_airbnb`.
3. **Connect.** Use the connection string from Atlas:

   ```bash
   mongosh "mongodb+srv://<cluster-host>/" --username <db-user>
   ```

4. **Select the database and sanity-check the starting state.**

   ```javascript
   use sample_airbnb
   db.listingsAndReviews.countDocuments()   // 5,555 per verified figures
   ```

5. **Run the analytics pipelines** from Sections 3.1 and 3.2. They read only from `listingsAndReviews` and do not modify it, so they can be run before or after normalization. After Pipeline 2, `review_scores` is still present, so they still work.
6. **Run normalization in order.** Pipeline 1, then Pipeline 2, then Pipeline 3. Do not run Pipeline 2 before Pipeline 1 has completed, because it deletes the only copy of the embedded reviews.

   ```javascript
   db.reviews.countDocuments()   // 149,792 per verified figures (not stated in the report)
   ```

**Warning.** Pipelines 1 and 2 modify the Atlas sample data in place, as the report did. Pipeline 2 is destructive. Restoring the original embedded structure requires reloading the sample dataset, which is outside the scope of the report.

---

## 5. Engineering Trade-Offs and Limitations

**Embedded vs. referenced**

| | Embedded `reviews` array | Referenced `reviews` collection |
|---|---|---|
| Reading a listing with its reviews | Single read | Needs `$lookup` (or a second query) |
| Document growth | Unbounded; 16 MB limit risk | Each review is a small standalone document |
| Adding a review | `$push` rewrites the listing document | Standalone insert |
| Indexing reviews | Nested in the array | Independent indexes possible |
| Collections to manage | One | Two, linked by `listing_id` |

The report presents the referenced model as the better fit for scale. The cost is that reading a listing together with its reviews now requires a join at query time.

**What this project does not claim**

- No benchmarks. The report gives no query timings, latency measurements, or speedups, and none are claimed here. The read/write amplification, cache, and indexing points are design reasoning, not measured results.
- No sharding or distributed deployment.
- No indexes were created or evaluated. Candidate indexes on `listing_id`, `date`, and `reviewer_name` are suggestions in the report only.
- No application layer. Work is limited to `mongosh` aggregation pipelines.

**Data quality and null handling**

- Some listings have no `review_scores` field and others have it set to `null`. Both pipelines filter these out with `$match` before computing averages or scores.
- Listings with a missing price or a price of 0, and listings with no bedrooms, are excluded from the weighted ranking.
- The cleanliness analysis excludes unrated listings, so its averages describe rated listings only.

**Interpretation limits**

- Perfect 10 averages for rare property types are attributed in the report to small sample sizes; per-type counts were not reported, so this is unconfirmed.
- All five top results in the weighted ranking scored exactly 10, and the pipeline has no tie-breaking sort field. Which tied listings appear in the top 5 is therefore not guaranteed to be stable. This is an observation about the pipeline as described, not something the report discusses.
- The weights (0.40 / 0.35 / 0.25) reflect one group's preferences and are not derived from data.

**Assumptions about normalization (general MongoDB behavior, not covered in the report)**

- `$unwind` drops listings whose `reviews` array is empty or missing, so such listings contribute no documents to `reviews`.
- Because `$merge` targets the collection being aggregated, behavior depends on MongoDB server version support for that pattern. The report ran it successfully on Atlas.

---

## Notes on Provenance

This project was completed as group coursework for CSCU9B4 under the AI Assessment Scale level 3 (AI Collaboration). Per the report, AI tools (Claude and Gemini) were used to discuss query structure, stage ordering, and wording of explanations; the group selected, edited, ran, and verified all final pipelines against `listingsAndReviews` in Atlas/`mongosh`. Dataset size figures in Section 1 are the author-verified numbers supplied alongside the report and do not appear in the report itself.

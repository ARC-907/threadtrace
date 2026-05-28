# Sources and Framework Attribution

ThreadTrace's enrichment layer codes correspondence across roughly 31
behavioral dimensions. Those dimensions are **informed by** established,
independently published academic frameworks in psychology, communication
science, and behavioral analysis.

This file credits every named framework the pipeline draws on, with its
primary author(s) and a citation, so that anyone using or forking ThreadTrace
can trace each idea back to its origin.

---

## What ThreadTrace does and does not claim

**ThreadTrace claims:** the pipeline, the data schema, the rubric prompts as
written in `pipeline/enrich/`, and the synthesis text in this `reference/`
directory are original work produced for this project.

**ThreadTrace does not claim:** authorship of, or any rights in, the academic
frameworks listed below. Those frameworks are the intellectual contribution of
their respective authors and remain so. ThreadTrace neither reproduces those
authors' texts nor presents their work as its own — the `reference/` files are
ThreadTrace's own paraphrased explanations of publicly known concepts, written
to document how the rubrics were designed.

ThreadTrace is decision-support and chronology tooling. It does not implement
any of these frameworks as a validated clinical or forensic instrument, and it
does not produce a diagnosis. See the disclaimer in every generated report.

---

## Frameworks credited

The table groups frameworks by the enrichment pass that draws on them.
Citations are to a primary or canonical published source; many of these
frameworks have a large secondary literature not enumerated here.

### Pass 1 — mechanical (speech acts, conversational structure)

| Concept used in ThreadTrace | Framework | Primary author(s) | Citation |
|---|---|---|---|
| Speech-act classification (assertive / directive / commissive / expressive / declarative) | Speech Act Theory | J. L. Austin; John R. Searle | Austin, J. L. (1962). *How to Do Things with Words.* Oxford University Press. — Searle, J. R. (1969). *Speech Acts: An Essay in the Philosophy of Language.* Cambridge University Press. |
| Conversational-maxim compliance (quantity, quality, relation, manner) | Gricean Maxims / Cooperative Principle | H. Paul Grice | Grice, H. P. (1975). "Logic and Conversation." In P. Cole & J. Morgan (eds.), *Syntax and Semantics, Vol. 3: Speech Acts* (pp. 41–58). Academic Press. |
| Adjacency pairs and turn-taking structure | Conversation Analysis | Harvey Sacks; Emanuel A. Schegloff; Gail Jefferson | Schegloff, E. A. & Sacks, H. (1973). "Opening Up Closings." *Semiotica*, 8(4), 289–327. — Sacks, H., Schegloff, E. A., & Jefferson, G. (1974). "A Simplest Systematics for the Organization of Turn-Taking for Conversation." *Language*, 50(4), 696–735. |
| Defense-mechanism reading (Pass 1 surface cues) | Defense-mechanism theory | Anna Freud; George E. Vaillant (see Pass 2) | Freud, A. (1936). *The Ego and the Mechanisms of Defence.* International Universities Press. |

### Pass 2 — interpretive (interpersonal position, physiological state, deception markers, defenses)

| Concept used in ThreadTrace | Framework | Primary author(s) | Citation |
|---|---|---|---|
| Interpersonal-position coding (affiliation / interdependence axes) | SASB — Structural Analysis of Social Behavior | Lorna Smith Benjamin | Benjamin, L. S. (1974). "Structural Analysis of Social Behavior." *Psychological Review*, 81(5), 392–425. |
| Physiological/affective state inference (regulated / mobilized / shutdown) | Polyvagal Theory | Stephen W. Porges | Porges, S. W. (2011). *The Polyvagal Theory: Neurophysiological Foundations of Emotions, Attachment, Communication, and Self-Regulation.* W. W. Norton. |
| Statement-content / credibility markers | CBCA — Criteria-Based Content Analysis (within Statement Validity Assessment) | Max Steller; Günter Köhnken | Steller, M. & Köhnken, G. (1989). "Criteria-Based Content Analysis." In D. C. Raskin (ed.), *Psychological Methods in Criminal Investigation and Evidence* (pp. 217–245). Springer. |
| Defense-mechanism maturity hierarchy (mature / neurotic / immature) | Hierarchy of Adaptive (Defense) Mechanisms | George E. Vaillant | Vaillant, G. E. (1977). *Adaptation to Life.* Little, Brown. — Vaillant, G. E. (1992). *Ego Mechanisms of Defense: A Guide for Clinicians and Researchers.* American Psychiatric Press. |
| Cognitive-distortion patterns | Cognitive distortions / cognitive therapy | Aaron T. Beck; David D. Burns | Beck, A. T. (1976). *Cognitive Therapy and the Emotional Disorders.* International Universities Press. — Burns, D. D. (1980). *Feeling Good: The New Mood Therapy.* William Morrow. |

### Pass 3 — dynamics (valence, escalation, repair)

| Concept used in ThreadTrace | Framework | Primary author(s) | Citation |
|---|---|---|---|
| Affective valence / dimensional emotion | Circumplex / dimensional models of affect | James A. Russell | Russell, J. A. (1980). "A Circumplex Model of Affect." *Journal of Personality and Social Psychology*, 39(6), 1161–1178. |
| Repair sequences and conflict de-escalation | Repair attempts in couples/communication research | John M. Gottman; Julie Schwartz Gottman | Gottman, J. M. (1999). *The Marriage Clinic: A Scientifically Based Marital Therapy.* W. W. Norton. |

### Pass 4 — relational (bids, demand–withdraw, conflict markers, attachment, emotion)

| Concept used in ThreadTrace | Framework | Primary author(s) | Citation |
|---|---|---|---|
| "Four Horsemen" conflict markers (criticism, contempt, defensiveness, stonewalling) | Gottman conflict research | John M. Gottman; Robert W. Levenson | Gottman, J. M. (1994). *What Predicts Divorce? The Relationship Between Marital Processes and Marital Outcomes.* Lawrence Erlbaum. — Gottman, J. M. & Silver, N. (1999). *The Seven Principles for Making Marriage Work.* Crown. |
| Bids for connection and turning-toward/away responses | Gottman "bids" research | John M. Gottman | Gottman, J. M. & DeClaire, J. (2001). *The Relationship Cure.* Crown. |
| Demand–withdraw interaction pattern | Demand–withdraw communication research | Andrew Christensen; Christopher L. Heavey | Christensen, A. & Heavey, C. L. (1990). "Gender and Social Structure in the Demand/Withdraw Pattern of Marital Interaction." *Journal of Personality and Social Psychology*, 59(1), 73–81. |
| Attachment activation | Attachment Theory | John Bowlby; Mary D. Salter Ainsworth | Bowlby, J. (1969). *Attachment and Loss, Vol. 1: Attachment.* Basic Books. — Ainsworth, M. D. S., Blehar, M. C., Waters, E., & Wall, S. (1978). *Patterns of Attachment.* Lawrence Erlbaum. |
| Valence–arousal–dominance emotion coding | PAD / VAD dimensional emotion model | Albert Mehrabian; James A. Russell | Mehrabian, A. & Russell, J. A. (1974). *An Approach to Environmental Psychology.* MIT Press. |

### Cross-cutting — influence and persuasion (referenced in `reference/Influence & Behavioral Science` and `reference/Negotiation`)

| Concept used in ThreadTrace | Framework | Primary author(s) | Citation |
|---|---|---|---|
| Principles of influence (reciprocity, commitment/consistency, social proof, authority, liking, scarcity, unity) | Cialdini's principles of persuasion | Robert B. Cialdini | Cialdini, R. B. (1984). *Influence: The Psychology of Persuasion.* Harper & Row. — Cialdini, R. B. (2016). *Pre-Suasion.* Simon & Schuster. |
| Negotiation framing and integrative bargaining | Principled negotiation | Roger Fisher; William Ury; Bruce Patton | Fisher, R., Ury, W., & Patton, B. (1991). *Getting to Yes: Negotiating Agreement Without Giving In* (2nd ed.). Penguin. |

---

## How to use this file

- **Forking ThreadTrace:** keep `SOURCES.md` and the `NOTICE` file with your
  fork so downstream users retain the attribution chain.
- **Adding a rubric:** if you add an enrichment dimension based on a named
  framework, add a row here crediting it. Treat that as part of the change,
  not an afterthought.
- **Citations are starting points.** Each framework above has a substantial
  literature. The citations identify a primary or canonical source; they are
  not a complete bibliography.

## Disclaimer

ThreadTrace is not affiliated with, endorsed by, or reviewed by any of the
authors or institutions named above. The behavioral coding it produces is an
automated approximation for decision-support purposes and is not a validated
clinical, forensic, or psychometric instrument. Do not present ThreadTrace
output as a diagnosis or as proof of anything.

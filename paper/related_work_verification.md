# Verification log for new references in related_work_draft.tex

Checked 2026-12-15. "Opened" means the page was fetched and read in this session. Where the primary page refused automated access (HTTP 403), the source that was opened instead is named.

## Related-work references

1. **Menick et al. 2022** (`menick2022gophercite`). J. Menick, M. Trebacz, V. Mikulik, J. Aslanides, F. Song, M. Chadwick, M. Glaese, S. Young, L. Campbell-Gillingham, G. Irving, N. McAleese. "Teaching language models to support answers with verified quotes." arXiv:2203.11147, 2022.
   - Opened: https://arxiv.org/abs/2203.11147
   - Supports: GopherCite answers questions while citing supporting quotes from search results or a given document, and can decline to answer when unsure. arXiv lists no venue, so the draft cites arXiv only.

2. **Bohnet et al. 2022** (`bohnet2022attributed`). B. Bohnet, V. Q. Tran, P. Verga, R. Aharoni, D. Andor, L. Baldini Soares, et al. (22 authors). "Attributed Question Answering: Evaluation and Modeling for Attributed Large Language Models." arXiv:2212.08037, 2022.
   - Opened: https://arxiv.org/abs/2212.08037
   - Supports: defines the Attributed QA task and a reproducible evaluation framework benchmarked against human annotations. No venue listed.

3. **Liu, Zhang, Liang 2023** (`liu2023verifiability`). N. F. Liu, T. Zhang, P. Liang. "Evaluating Verifiability in Generative Search Engines." Findings of EMNLP 2023.
   - Opened: https://arxiv.org/abs/2304.09848 (comment: "to appear in Findings of EMNLP 2023")
   - Supports: human audit of four generative search engines. Only 51.5% of generated sentences were fully supported by their citations ("about half" in the draft), and 74.5% of citations supported their sentence.

4. **Weller et al. 2024** (`weller2024according`). O. Weller, M. Marone, N. Weir, D. Lawrie, D. Khashabi, B. Van Durme. "'According to ...': Prompting Language Models Improves Quoting from Pre-Training Data." EACL 2024.
   - Opened: https://arxiv.org/abs/2305.13252 (comment: "Accepted to EACL 2024")
   - Supports: "according-to" prompts raise QUIP-Score (how much of the answer is quoted from the source corpus) and often improve end-task performance. Note: the quoting is from pre-training data, not from a supplied document. The draft calls it the "closest precedent" for prompting effects, not the same setting.

5. **DeYoung et al. 2020** (`deyoung2020eraser`). J. DeYoung, S. Jain, N. F. Rajani, E. Lehman, C. Xiong, R. Socher, B. C. Wallace. "ERASER: A Benchmark to Evaluate Rationalized NLP Models." ACL 2020.
   - Opened: https://arxiv.org/abs/1911.03429 (comment: "Accepted as a long paper to ACL 2020")
   - Supports: benchmark of datasets with human-annotated supporting evidence (rationales) and metrics for how model rationales match humans' and reflect the model's predictions. Pages omitted.

6. **Tam et al. 2024** (`tam2024speak`). Z. R. Tam, C.-K. Wu, Y.-L. Tsai, C.-Y. Lin, H.-y. Lee, Y.-N. Chen. "Let Me Speak Freely? A Study on the Impact of Format Restrictions on Large Language Model Performance." EMNLP 2024 Industry Track, pages 1218-1236.
   - Opened: https://aclanthology.org/2024.emnlp-industry.91/ , https://arxiv.org/abs/2408.02442 , https://arxiv.org/html/2408.02442v3
   - Supports: format restrictions (JSON, XML; via format instructions and JSON mode) significantly lower reasoning performance, more so for stricter constraints. For classification, "JSON-mode performs competitively, and in some cases, surpasses" the other methods. Section 5.3: parsing errors are not the main cause of the gap and "can be effectively mitigated through a simple corrective step" (Claude-3-Haiku reformats failed outputs). They evaluate LLaMA-3-8B and Gemma-2-9B among others. YAML removed from the draft because I did not confirm it.

7. **Geng et al. 2025** (`geng2025jsonschemabench`). S. Geng, H. Cooper, M. Moskal, S. Jenkins, J. Berman, N. Ranchin, R. West, E. Horvitz, H. Nori. "JSONSchemaBench: A Rigorous Benchmark of Structured Outputs for Language Models." arXiv:2501.10868, 2025.
   - Opened: https://arxiv.org/abs/2501.10868 , https://arxiv.org/html/2501.10868
   - Supports: 10K real-world JSON schemas, six frameworks. Intro says constrained decoding "consistently improves the performance of downstream tasks up to 4%"; Table 8: every framework beat the unconstrained LM-only baseline on Last Letters, Shuffle Objects and GSM8K. Cites Tam et al. and a rebuttal. No venue listed.

8. **Koreeda and Manning 2021** (`koreeda2021contractnli`). Y. Koreeda, C. D. Manning. "ContractNLI: A Dataset for Document-level Natural Language Inference for Contracts." Findings of EMNLP 2021.
   - Opened: https://arxiv.org/abs/2110.01799
   - Supports: classify each hypothesis as entailed / contradicted / not mentioned by a contract and identify evidence spans; 607 contracts.

9. **Guha et al. 2023** (`guha2023legalbench`). N. Guha, J. Nyarko, D. E. Ho, C. Ré, A. Chilton, et al. (40 authors). "LegalBench: A Collaboratively Built Benchmark for Measuring Legal Reasoning in Large Language Models." NeurIPS 2023 Datasets and Benchmarks Track.
   - Opened: https://arxiv.org/abs/2308.11462 , https://proceedings.neurips.cc/paper_files/paper/2023/hash/89e44582fd28ddfea1ea4dcb0ebbf4b0-Abstract-Datasets_and_Benchmarks.html
   - Supports: 162 tasks covering six types of legal reasoning, designed by legal professionals.

10. **Yao et al. 2024** (`yao2024taubench`). S. Yao, N. Shinn, P. Razavi, K. Narasimhan. "τ-bench: A Benchmark for Tool-Agent-User Interaction in Real-World Domains." arXiv:2406.12045, 2024.
    - Opened: https://arxiv.org/abs/2406.12045 , https://arxiv.org/html/2406.12045
    - Supports: agent gets domain API tools and policy guidelines and converses with an LM-simulated user; scored by comparing final database state with an annotated goal state. Airline policy was written by the authors, "with inspiration (and simplification) from their real-world counterparts"; it covers booking, baggage, changes ("Basic economy flights cannot be modified"), cancellations (24 h, airline-cancelled, insurance/cabin) and refunds. Database (500 users, 300 flights, 2,000 reservations) was sampled by gpt-4-written code. No specific real airline is named. A later venue (possibly ICLR 2025) is UNVERIFIED, so arXiv is cited.

11. **Moffatt v. Air Canada, 2024 BCCRT 149** (`moffatt2024aircanada`). British Columbia Civil Resolution Tribunal, Tribunal Member Christopher C. Rivers, 14 February 2024.
    - Primary pages (CanLII; decisions.civilresolutionbc.ca/crt/crtd/en/525448/1/document.do) returned HTTP 403, and a curl fallback was not permitted, so the decision text itself was NOT read.
    - Opened instead: https://www.legal500.com/intelligence/canada/technology/airline-ordered-to-compensate-a-bc-man-because-its-chatbot-provided-inaccurate-information (Mondaq/Legal500 case note). It confirms citation 2024 BCCRT 149, member Rivers, the chatbot saying a bereavement-fare request could be made "within 90 days of the date your ticket was issued" (retroactively), Air Canada's argument that it was not liable for the chatbot and that the linked bereavement page controlled, a finding of negligent misrepresentation ("did not take reasonable care to ensure its chatbot was accurate"), and $650.88 damages plus interest and fees. The decision date (14 Feb 2024) comes from the CRT search-result snippet. **Recommend the author open the decision once before submission.**

## Tool citations

12. **Robertson and Zaragoza 2009** (`robertson2009bm25`). "The Probabilistic Relevance Framework: BM25 and Beyond." Foundations and Trends in Information Retrieval, 2009.
    - Opened: https://api.crossref.org/works/10.1561/1500000019 (publisher page 403).
    - Crossref gives volume 4, issue 1-2, pages 1-174, which conflicts with the commonly cited 3(4):333-389. Because of the conflict, volume and pages are omitted. Used in main.tex line 468 (BM25 retriever).

13. **Xiao et al. 2024** (`xiao2024cpack`). S. Xiao, Z. Liu, P. Zhang, N. Muennighoff, D. Lian, J.-Y. Nie. "C-Pack: Packed Resources For General Chinese Embeddings." SIGIR 2024.
    - Opened: https://arxiv.org/abs/2309.07597 (comment "SIGIR 2024"), https://huggingface.co/BAAI/bge-small-en-v1.5 (model card asks users to cite C-Pack, arXiv 2309.07597). Releases the embedding models (C-TEM, with English models) behind BGE. Used for `bge-small-en-v1.5`, line 468.

14. **Cormack, Clarke, Buettcher 2009** (`cormack2009rrf`). "Reciprocal rank fusion outperforms Condorcet and individual rank learning methods." SIGIR 2009, pages 758-759.
    - Opened: https://api.crossref.org/works/10.1145/1571941.1572114 (ACM page 403). Used for reciprocal-rank fusion, line 468.

15. **Qwen Team 2024** (`qwen2024qwen25`). "Qwen2.5 Technical Report." arXiv:2412.15115 (credited to "Qwen", An Yang and 41 others).
    - Opened: https://arxiv.org/abs/2412.15115 . Used at line 151 (Qwen2.5-7B-Instruct).

16. **Efron and Tibshirani 1994** (`efron1994bootstrap`). An Introduction to the Bootstrap. Chapman and Hall/CRC.
    - Opened: https://api.crossref.org/works/10.1201/9780429246593 and https://www.routledge.com/An-Introduction-to-the-Bootstrap/Efron-Tibshirani/p/book/9780412042317 ; both give 1994. It is often cited as 1993 (copyright year); I used the year the sources I opened show. Used at line 176 (bootstrap intervals).

17. **Cohen 1960** (`cohen1960kappa`). "A Coefficient of Agreement for Nominal Scales." Educational and Psychological Measurement 20(1):37-46.
    - Opened: https://api.crossref.org/works/10.1177/001316446002000104 . Used at line 119 (Table iaa, Cohen's κ).

18. **Landis and Koch 1977** (`landis1977kappa`). "The Measurement of Observer Agreement for Categorical Data." Biometrics 33(1):159-174.
    - Opened: https://api.crossref.org/works/10.2307/2529310 (volume 33, issue 1, start page 159) and https://imaging.mrc-cbu.cam.ac.uk/statswiki/FAQ/kappa/magnitude (gives pages 159-174 and the 0.41-0.60 "moderate" band). The original article was not opened (JSTOR did not load). Used at line 501 ("Moderate human agreement").

19. **Wilson 1927** (`wilson1927interval`). E. B. Wilson. "Probable Inference, the Law of Succession, and Statistical Inference." JASA 22(158):209-212.
    - Opened: https://api.crossref.org/works/10.1080/01621459.1927.10502953 . Used at line 259 (Wilson 95% interval).

## Checked and dropped

- **Yuan et al. 2025**, "Quantifying the Impact of Structured Output Format on Large Language Models through Causal Inference," arXiv:2509.21791 (opened https://arxiv.org/abs/2509.21791; reports no causal effect of format in 43 of 48 scenarios). Verified, but dropped to keep the reference count down. It can be added after Geng et al. in the format paragraph if wanted.
- No 2024-2026 paper on LLM extraction with source grounding or provenance was checked well enough to cite. None added.

## Usage confirmed in main.tex (grep)

BM25, bge-small-en-v1.5 and reciprocal-rank fusion (line 468); Qwen2.5-7B-Instruct (151); bootstrap intervals (176, plus paired and document-level bootstrap elsewhere); Cohen's κ (Table iaa, 119-123); "moderate" agreement (abstract 35, discussion 501); Wilson interval (259). All are used.

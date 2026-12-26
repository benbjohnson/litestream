## Description
<!--- Describe your changes concisely in your own words -->

## Discovery Context
<!--- Check one honestly -->
- [ ] Encountered in production / real Litestream usage
- [ ] Found via code inspection / AI audit (must include a local runnable reproduction below)

## Motivation and Context
<!--- Why is this change required? Link the issue or show the local reproduction that fails on main -->
Fixes #(issue number)

## How Has This Been Tested?
<!--- Include exact runnable commands (e.g., `go test -race ...`) proving the bug fails before and passes after -->

## Performance & Maintainability Impact
<!--- Confirm no hot-path regressions (include benchmarks/measurements if touching Sync, ReadAt/WriteAt, or monitor loops) and no unrequested features or unnecessary complexity -->

## AI Use
<!--- Name any AI tools used and what they did (e.g., found bug, wrote fix, wrote tests), or write "None" -->

## Types of changes
<!--- What types of changes does your code introduce? -->
- [ ] Bug fix (non-breaking change which fixes an issue)
- [ ] New feature (non-breaking change which adds functionality — must have an accepted issue first)
- [ ] Breaking change (would cause existing functionality to not work as expected)

## Checklist
<!--- Go over all the following points, and put an `x` in all the boxes that apply -->
- [ ] I have read the entire diff and can explain every line without relying on an AI transcript
- [ ] I reproduced the bug locally on `main` and verified my fix resolves it
- [ ] I verified this change introduces no performance penalties, no unrequested features, and keeps the code simple and maintainable
- [ ] My code follows the code style of this project (`go fmt`, `go vet`, `pre-commit run --all-files`)
- [ ] I have tested my changes (`go test -race ./...`)
- [ ] I have updated the documentation accordingly (if needed)

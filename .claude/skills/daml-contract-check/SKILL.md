---
name: daml-contract-check
description: "Run the static ribbon and pane wiring checks (Config.daml classNames, refIDs, reachability, captions, icons, keytips, images, XAML command bindings) on any OS. Use after any change to Config.daml, a ribbon button, a dockpane XAML, or a view model's ICommand properties."
---

# DAML and XAML contract check

ArcGIS Pro only reports most wiring mistakes when someone clicks the broken
button on Windows. `DuckDBGeoparquet.Tests/AddinContractTests.cs` catches them
on any OS by reading `Config.daml` and `Views/*.xaml` as text.

## Run

```
dotnet test DuckDBGeoparquet.Tests --filter "FullyQualifiedName~AddinContract"
xmllint --noout Config.daml Views/*.xaml
```

## What each failure means

| Test | Fix |
|---|---|
| `EveryDamlClassName_HasAClass` | Rename the class or the DAML `className`. Never rename DAML ids (they are stable API). |
| `EveryRefId_PointsAtSomethingDefined` | A group or tab references an id that was removed or misspelled. |
| `EveryButtonAndTool_IsReachable` | Put the control on a group or menu, or start it from code by its id string (`SetCurrentToolAsync("<id>")`). |
| `RibbonButtons_HaveDistinctCaptions` | Two placed buttons read the same; change a caption. |
| `RibbonButtons_HaveDistinctIcons_ExceptKnownDebt` | Give the new button its own icon in `Images/` and `DarkImages/`. Never add to `KnownSharedIcons`. |
| `KnownSharedIcons_IsStillAccurate` | An icon was fixed; remove those ids from `KnownSharedIcons`. |
| `RibbonImages_AreShippedInLightAndDarkThemes` | Add the missing PNG (both themes). |
| `Keytips_AreUniqueOnTheTab` | Pick an unused keytip letter. |
| `XamlCommandBindings_ExistOnTheViewModel` | Add the `ICommand` property to the view model, or fix the binding name. |
| `EveryPaneXaml_IsCoveredByTheBindingCheck` | Add the new XAML and its view model to the `InlineData` list. |

## Gotchas

- These checks read text; they don't prove a button does the right thing.
  That's the Windows run in `docs/testing/windows-ui-test.md` (skill
  `pro-addin-ui-test`).
- `Config.daml` XSD validation needs `ArcGIS.Desktop.Framework.xsd` from a Pro
  install, so it runs on Windows (the CI build loads the DAML), not here.
